//! The thin server around the Forkline engine.
//!
//! Everything here is glue over existing crates: axum for HTTP, tonic for
//! gRPC, tracing-subscriber for logs, clap for the CLI. A binary registers its
//! modules and hands the registry to [`cli::main_with`]:
//!
//! ```ignore
//! fn main() -> std::process::ExitCode {
//!     let registry = Registry::builder() /* .decode::<...>(...) */ .build().expect("registry");
//!     forkline_server::cli::main_with(registry)
//! }
//! ```

#![forbid(unsafe_code)]

#[cfg(feature = "jemalloc")]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

pub mod admin;
pub mod admission;
#[cfg(feature = "jemalloc")]
mod allocator;
mod allow;
pub mod cli;
pub mod config;
pub mod grpc;
pub mod http;
mod http_serve;
pub mod source;
mod status;
mod task_polls;
pub mod tcp;
pub mod telemetry;

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use forkline_engine::Engine;
use prometheus_client::registry::Registry as MetricsRegistry;
use tokio::net::TcpListener;
use tokio::task::JoinSet;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

pub use admin::Reloader;
pub use config::ServerConfig;
pub use source::{RunningSource, Source};

use crate::admission::{Admission, Gate};
use crate::config::TcpListenerConfig;

/// The server could not start or stopped with an error.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ServerError {
    /// Server configuration is invalid.
    #[error("server config: {0}")]
    Config(String),
    /// A listener could not bind.
    #[error("cannot bind {addr}: {source}")]
    Bind {
        /// Address.
        addr: SocketAddr,
        /// Underlying error.
        source: std::io::Error,
    },
    /// A listener failed while serving.
    #[error("{listener} listener failed: {message}")]
    Serve {
        /// `http`, `grpc`, `tcp` or `admin`.
        listener: &'static str,
        /// What went wrong.
        message: String,
    },
}

/// A listener that is bound and ready to serve.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Bound {
    /// HTTP listener and its local address.
    Http(SocketAddr),
    /// gRPC listener and its local address.
    Grpc(SocketAddr),
    /// Length-delimited TCP listener and its local address.
    Tcp(SocketAddr),
    /// Admin listener and its local address.
    Admin(SocketAddr),
}

/// Optional pieces a server binary supplies.
#[derive(Clone, Default)]
pub struct Hooks {
    /// Called by `POST /admin/reload` (and the CLI's SIGHUP and file watcher).
    pub reloader: Option<Reloader>,
    /// Rendered at `GET /metrics` (see [`telemetry::metrics_registry`]).
    pub metrics: Option<Arc<MetricsRegistry>>,
    /// Sources besides the listeners; each runs if `server.toml` has its
    /// section (see [`source`]).
    pub sources: Vec<Arc<dyn Source>>,
}

impl std::fmt::Debug for Hooks {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Hooks")
            .field("reloader", &self.reloader.is_some())
            .field("metrics", &self.metrics.is_some())
            .field("sources", &self.sources.iter().map(|s| s.section()).collect::<Vec<_>>())
            .finish()
    }
}

/// All listeners bound; call [`BoundServer::run`] to serve.
#[derive(Debug)]
pub struct BoundServer {
    http: Vec<(TcpListener, axum::Router, http_serve::Versions, http_serve::Timeouts)>,
    grpc: Vec<(TcpListener, grpc::GrpcPlans, http_serve::Timeouts)>,
    tcp: Vec<(TcpListener, TcpListenerConfig, Gate)>,
    admin: Option<(TcpListener, axum::Router, AdminThreads)>,
    sources: source::Running,
    bound: Vec<Bound>,
    engine: Arc<Engine>,
    admission: Option<Arc<Admission>>,
    ready: Arc<AtomicBool>,
    hard_stop: CancellationToken,
    drain_timeout: Duration,
}

impl BoundServer {
    /// Check the config against the engine's plans and bind every listener.
    pub async fn bind(config: &ServerConfig, engine: Arc<Engine>) -> Result<Self, ServerError> {
        Self::bind_with(config, engine, Hooks::default()).await
    }

    /// Like [`bind`](Self::bind), with a reloader and a metrics handle for the admin listener.
    pub async fn bind_with(config: &ServerConfig, engine: Arc<Engine>, hooks: Hooks) -> Result<Self, ServerError> {
        let configured: Vec<&Arc<dyn Source>> =
            hooks.sources.iter().filter(|s| config.sections.contains_key(s.section())).collect();
        config.validate_with(&engine, !configured.is_empty()).map_err(ServerError::Config)?;
        let mut problems = Vec::new();
        let mut source_plans = Vec::new();
        for source in &configured {
            match source.check(&config.sections[source.section()], &engine) {
                Ok(plans) => source_plans.extend(plans),
                Err(found) => problems.extend(found.into_iter().map(|p| format!("{}: {p}", source.section()))),
            }
        }
        if let Some(name) = config.sections.keys().find(|name| !hooks.sources.iter().any(|s| s.section() == *name)) {
            problems.push(format!("`{name}`: no source of that kind is registered"));
        }
        if !problems.is_empty() {
            return Err(ServerError::Config(problems.join("; ")));
        }
        // From here on, a reload that drops a plan a listener or source
        // serves is rejected.
        engine.require_plans(config.served_plans());
        engine.require_plans(source_plans);
        let mut running = Vec::new();
        for source in configured {
            let started = source
                .start(&config.sections[source.section()], engine.clone())
                .map_err(|e| ServerError::Config(format!("{}: {e}", source.section())))?;
            running.push(started);
        }
        let sources = source::Running(Arc::new(running));
        engine.set_slow_poll(config.runtime.slow_poll());
        let admission = config.admission.as_ref().map(|a| Arc::new(Admission::new(a)));
        if let Some(a) = &config.admission {
            engine.set_max_queue(a.max_queue_ms.map(Duration::from_millis));
        }
        let ready = Arc::new(AtomicBool::new(true));
        let hard_stop = CancellationToken::new();
        let mut server = BoundServer {
            http: Vec::new(),
            grpc: Vec::new(),
            tcp: Vec::new(),
            admin: None,
            sources: sources.clone(),
            bound: Vec::new(),
            engine: engine.clone(),
            admission: admission.clone(),
            ready: ready.clone(),
            hard_stop: hard_stop.clone(),
            drain_timeout: Duration::from_millis(config.shutdown.drain_timeout_ms),
        };
        let mut listener_labels = Vec::new();
        for listener in &config.http {
            let tcp = bind(listener.addr).await?;
            let addr = local_addr(&tcp, listener.addr)?;
            server.bound.push(Bound::Http(addr));
            listener_labels.push(format!("http:{addr}"));
            let gate = Gate::new(admission.clone(), format!("http:{addr}"), hard_stop.clone());
            let router = http::gated_router(engine.clone(), &listener.routes, listener.max_body_bytes, gate);
            server.http.push((tcp, router, listener.versions(), listener.timeouts()));
        }
        for listener in &config.grpc {
            let tcp = bind(listener.addr).await?;
            let addr = local_addr(&tcp, listener.addr)?;
            server.bound.push(Bound::Grpc(addr));
            listener_labels.push(format!("grpc:{addr}"));
            let gate = Gate::new(admission.clone(), format!("grpc:{addr}"), hard_stop.clone());
            server.grpc.push((
                tcp,
                grpc::GrpcPlans::gated(engine.clone(), &listener.methods, gate),
                listener.timeouts(),
            ));
        }
        for listener in &config.tcp {
            let tcp = bind(listener.addr).await?;
            let addr = local_addr(&tcp, listener.addr)?;
            server.bound.push(Bound::Tcp(addr));
            listener_labels.push(format!("tcp:{addr}"));
            let gate = Gate::new(admission.clone(), format!("tcp:{addr}"), hard_stop.clone());
            server.tcp.push((tcp, listener.clone(), gate));
        }
        if let Some(admin) = &config.admin {
            let tcp = bind(admin.addr).await?;
            server.bound.push(Bound::Admin(local_addr(&tcp, admin.addr)?));
            let state = admin::AdminState {
                main: tokio::runtime::Handle::current(),
                engine,
                reloader: hooks.reloader,
                metrics: hooks.metrics,
                ready,
                allow: Arc::new(admin::parse_allow(&admin.allow)),
                show_config: admin.show_config,
                described: Arc::default(),
                listeners: Arc::new(listener_labels),
                slots: Arc::new(tokio::sync::Semaphore::new(admin::MAX_ADMIN_REQUESTS)),
                sources,
            };
            let threads = AdminThreads { workers: admin.worker_threads, blocking: admin.blocking_threads };
            server.admin = Some((tcp, admin::router(state), threads));
        }
        Ok(server)
    }

    /// The bound listeners, in config order (HTTP, gRPC, TCP, then admin).
    pub fn bound(&self) -> &[Bound] {
        &self.bound
    }

    /// The admission controller, if configured.
    pub fn admission(&self) -> Option<&Arc<Admission>> {
        self.admission.as_ref()
    }

    /// Serve until `shutdown` is cancelled. Then: readiness turns false,
    /// listeners stop accepting, in-flight requests get up to the drain
    /// timeout to finish (the rest are cancelled), detached paths get what is
    /// left of it, and the admin listener stops last.
    pub async fn run(self, shutdown: CancellationToken) -> Result<(), ServerError> {
        // The admin server first, so a failure to start it stops startup.
        let admin_stop = CancellationToken::new();
        let admin = match self.admin {
            Some((tcp, router, threads)) => Some(start_admin(tcp, router, threads, admin_stop.clone())?),
            None => None,
        };
        let mut listeners: JoinSet<Result<(), ServerError>> = JoinSet::new();
        for (tcp, router, versions, timeouts) in self.http {
            let stop = shutdown.clone();
            listeners.spawn(async move {
                http_serve::serve(tcp, router, versions, timeouts, stop).await;
                Ok(())
            });
        }
        for (tcp, plans, timeouts) in self.grpc {
            let stop = shutdown.clone();
            listeners.spawn(async move {
                http_serve::serve(tcp, plans, http_serve::Versions::Http2, timeouts, stop).await;
                Ok(())
            });
        }
        for (tcp, config, gate) in self.tcp {
            let (engine, stop) = (self.engine.clone(), shutdown.clone());
            listeners.spawn(async move {
                tcp::serve(tcp, engine, gate, config, stop)
                    .await
                    .map_err(|e| ServerError::Serve { listener: "tcp", message: e.to_string() })
            });
        }
        for source in self.sources.iter().cloned() {
            let run = source.run(shutdown.clone(), self.drain_timeout);
            listeners
                .spawn(async move { run.await.map_err(|message| ServerError::Serve { listener: "source", message }) });
        }

        // Serve until asked to stop, or until a listener fails.
        let mut result = Ok(());
        tokio::select! {
            () = shutdown.cancelled() => {}
            Some(joined) = listeners.join_next() => {
                let outcome = joined.unwrap_or_else(|e| Err(ServerError::Serve { listener: "task", message: e.to_string() }));
                if let Err(e) = outcome {
                    tracing::error!(error = %e, "listener stopped");
                    result = Err(e);
                }
                shutdown.cancel();
            }
        }

        // Drain.
        self.ready.store(false, Ordering::Release);
        let started = Instant::now();
        let drained = tokio::time::timeout(self.drain_timeout, async {
            while let Some(joined) = listeners.join_next().await {
                if let Ok(Err(e)) = joined {
                    tracing::error!(error = %e, "listener stopped with an error while draining");
                }
            }
        })
        .await;
        if drained.is_err() {
            // Cut off the requests still running (they answer "shutting down"),
            // give the listeners a moment to close their connections, then abort.
            tracing::warn!("drain timeout; cancelling the requests still running");
            self.hard_stop.cancel();
            let closed =
                tokio::time::timeout(Duration::from_secs(1), async { while listeners.join_next().await.is_some() {} })
                    .await;
            if closed.is_err() {
                listeners.abort_all();
                while listeners.join_next().await.is_some() {}
            }
        }
        let left = self.drain_timeout.saturating_sub(started.elapsed());
        let pending = self.engine.detached_running();
        if pending > 0 {
            tracing::info!(requests = pending, "waiting for detached paths");
            if tokio::time::timeout(left, self.engine.wait_detached()).await.is_err() {
                tracing::warn!(requests = self.engine.detached_running(), "drain timeout; detached paths abandoned");
            }
        }
        admin_stop.cancel();
        if let Some(admin) = admin {
            // The admin runtime gets 1 s to finish its requests; it was told to
            // stop above, so this only waits for that.
            if tokio::time::timeout(ADMIN_SHUTDOWN + Duration::from_secs(1), admin).await.is_err() {
                tracing::warn!("the admin server did not stop in time");
            }
        }
        result
    }
}

/// The admin server's thread counts.
#[derive(Clone, Copy, Debug)]
struct AdminThreads {
    workers: usize,
    blocking: usize,
}

/// How long the admin runtime gets to finish its requests at shutdown.
const ADMIN_SHUTDOWN: Duration = Duration::from_secs(1);

/// Serve the admin router on its own runtime, on its own thread, until `stop`
/// is cancelled. The returned task ends when that thread has finished. If the
/// admin server stops on its own (it never should), it logs an error and
/// traffic is still served; `/healthz` then stops answering, so a liveness
/// probe restarts the process.
fn start_admin(
    tcp: TcpListener,
    router: axum::Router,
    threads: AdminThreads,
    stop: CancellationToken,
) -> Result<tokio::task::JoinHandle<()>, ServerError> {
    let fail = |e: std::io::Error| ServerError::Serve { listener: "admin", message: e.to_string() };
    // The socket was bound on the main runtime; it moves to the admin one.
    let std_tcp = tcp.into_std().map_err(fail)?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads.workers.max(1))
        .max_blocking_threads(threads.blocking.max(1))
        .thread_name("forkline-admin")
        .enable_all()
        .build()
        .map_err(fail)?;
    let (done, finished) = tokio::sync::oneshot::channel::<bool>();
    let thread_stop = stop.clone();
    std::thread::Builder::new()
        .name("forkline-admin".into())
        .spawn(move || {
            runtime.block_on(async {
                match TcpListener::from_std(std_tcp) {
                    Ok(tcp) => {
                        http_serve::serve(
                            tcp,
                            router,
                            http_serve::Versions::Http1,
                            ADMIN_TIMEOUTS,
                            thread_stop.clone(),
                        )
                        .await;
                    }
                    Err(e) => tracing::error!(error = %e, "the admin server cannot take over its socket"),
                }
            });
            // Off any async context, so the runtime may be dropped here.
            runtime.shutdown_timeout(ADMIN_SHUTDOWN);
            let _ = done.send(thread_stop.is_cancelled());
        })
        .map_err(fail)?;
    Ok(tokio::spawn(async move {
        match finished.await {
            Ok(true) => {}
            Ok(false) => tracing::error!("the admin server stopped on its own; traffic is still served"),
            Err(_) => tracing::error!("the admin server's thread panicked; traffic is still served"),
        }
    }))
}

/// The admin listener's timeouts: the HTTP listeners' defaults.
const ADMIN_TIMEOUTS: http_serve::Timeouts = http_serve::Timeouts {
    header_read: Duration::from_millis(config::DEFAULT_HTTP_TIMEOUT_MS),
    idle: Duration::from_millis(config::DEFAULT_HTTP_TIMEOUT_MS),
};

async fn bind(addr: SocketAddr) -> Result<TcpListener, ServerError> {
    TcpListener::bind(addr).await.map_err(|source| ServerError::Bind { addr, source })
}

fn local_addr(tcp: &TcpListener, addr: SocketAddr) -> Result<SocketAddr, ServerError> {
    tcp.local_addr().map_err(|source| ServerError::Bind { addr, source })
}

/// Cancel `token` on Ctrl-C or SIGTERM.
pub async fn cancel_on_signal(token: CancellationToken) {
    let ctrl_c = tokio::signal::ctrl_c();
    #[cfg(unix)]
    {
        let mut term = match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(term) => term,
            Err(e) => {
                tracing::warn!(error = %e, "cannot listen for SIGTERM; Ctrl-C only");
                let _ = ctrl_c.await;
                token.cancel();
                return;
            }
        };
        tokio::select! {
            _ = ctrl_c => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = ctrl_c.await;
    }
    tracing::info!("shutdown requested; draining");
    token.cancel();
}
