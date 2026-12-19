//! Sources: what feeds a server requests besides its listeners, such as a
//! Kafka consumer. A source reads its own section of `server.toml`, starts
//! with the server, reports whether it is ready, and stops with it, inside
//! the drain timeout.
//!
//! ```ignore
//! forkline_server::cli::App::new(registry)
//!     .service_kinds(ServiceKinds::default().register("kafka", forkline_kafka::producer))
//!     .source(forkline_kafka::source())
//!     .run()
//! ```

use std::sync::Arc;
use std::time::Duration;

use forkline_core::node::BoxFuture;
use forkline_engine::Engine;
use tokio_util::sync::CancellationToken;

/// A kind of source, registered with [`App::source`](crate::cli::App::source)
/// or [`Hooks::sources`](crate::Hooks).
pub trait Source: Send + Sync + std::fmt::Debug + 'static {
    /// The top-level `server.toml` key it reads, such as `kafka` for
    /// `[[kafka]]`. A server with this source accepts the key; one without
    /// rejects it as unknown.
    fn section(&self) -> &'static str;

    /// Check the section against the plans, without connecting to anything,
    /// and return the plans it runs: they must stay served across reloads.
    /// Fails with every problem found.
    fn check(&self, section: &toml::Value, engine: &Engine) -> Result<Vec<String>, Vec<String>>;

    /// Add its metrics to the server's registry.
    fn register_metrics(&self, registry: &mut prometheus_client::registry::Registry) {
        let _ = registry;
    }

    /// Build what runs, after [`check`](Self::check) passed. It may connect;
    /// it starts taking work only in [`RunningSource::run`].
    fn start(&self, section: &toml::Value, engine: Arc<Engine>) -> Result<Arc<dyn RunningSource>, String>;
}

/// A started source.
pub trait RunningSource: Send + Sync + 'static {
    /// Take work until `stop` is cancelled. Then stop taking more, give the
    /// work in flight up to `drain` to finish (cancelling what is left),
    /// and return. An error stops the server, as a failed listener does.
    fn run(self: Arc<Self>, stop: CancellationToken, drain: Duration) -> BoxFuture<'static, Result<(), String>>;

    /// Why it can't do its work now, one sentence each; empty when it can.
    /// `/readyz` answers 503 with them.
    fn problems(&self) -> Vec<String>;

    /// Its state as JSON, for `GET /admin/sources`.
    fn describe(&self) -> serde_json::Value;
}

/// Every running source, for the server and its admin listener.
#[derive(Clone, Default)]
pub(crate) struct Running(pub(crate) Arc<Vec<Arc<dyn RunningSource>>>);

impl std::ops::Deref for Running {
    type Target = [Arc<dyn RunningSource>];
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl std::fmt::Debug for Running {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} sources", self.0.len())
    }
}
