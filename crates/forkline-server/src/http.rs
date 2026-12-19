//! HTTP adapter: each configured path runs a plan on GET or POST. The body
//! (empty for a GET) goes to the decoder; the query string is in
//! [`RequestEnv::query`].

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;

use axum::Router;
use axum::extract::{ConnectInfo, DefaultBodyLimit};
use axum::response::{IntoResponse, Response};
use axum::routing::{MethodFilter, on};
use bytes::Bytes;
use forkline_core::{Protocol, Reply, RequestEnv, Status};
use forkline_engine::{Engine, EngineError, Request};
use http::{HeaderMap, StatusCode, Uri};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

use crate::admission::Gate;
use crate::status::http_status;

/// Build the router for one listener, without admission control. Serve it
/// with `into_make_service_with_connect_info::<SocketAddr>()`.
pub fn router(engine: Arc<Engine>, routes: &BTreeMap<String, String>) -> Router {
    gated_router(
        engine,
        routes,
        crate::config::DEFAULT_MAX_BODY_BYTES,
        Gate::new(None, "http".into(), CancellationToken::new()),
    )
}

pub(crate) fn gated_router(
    engine: Arc<Engine>,
    routes: &BTreeMap<String, String>,
    max_body: usize,
    gate: Gate,
) -> Router {
    let mut router = Router::new();
    for (path, plan) in routes {
        let engine = engine.clone();
        let gate = gate.clone();
        let plan: Arc<str> = Arc::from(plan.as_str());
        let route: Arc<str> = Arc::from(path.as_str());
        router = router.route(
            path,
            on(
                MethodFilter::GET.or(MethodFilter::POST),
                move |ConnectInfo(peer): ConnectInfo<SocketAddr>, uri: Uri, headers: HeaderMap, body: Bytes| {
                    let received_at = Instant::now();
                    let pass = gate.enter();
                    let span = crate::telemetry::inbound_span("http", &headers);
                    let env = RequestEnv {
                        protocol: Protocol::Http,
                        peer: Some(peer),
                        received_at,
                        inbound_deadline: None,
                        route: route.to_string(),
                        query: uri.query().map(str::to_owned),
                        metadata: headers,
                    };
                    async move {
                        let Some(_pass) = pass else { return overloaded() };
                        match gate.guard(engine.call(&plan, Request { body, env })).instrument(span).await {
                            Some(result) => to_response(result),
                            None => shutting_down(),
                        }
                    }
                },
            ),
        );
    }
    router.layer(DefaultBodyLimit::max(max_body))
}

fn shutting_down() -> Response {
    (StatusCode::SERVICE_UNAVAILABLE, "shutting down").into_response()
}

fn overloaded() -> Response {
    (StatusCode::SERVICE_UNAVAILABLE, [(http::header::RETRY_AFTER, "1")], "overloaded").into_response()
}

fn to_response(result: Result<Reply, EngineError>) -> Response {
    match result {
        Ok(reply) => {
            let status = match reply.status {
                Status::Ok => StatusCode::OK,
                Status::Error(kind) => http_status(kind),
            };
            let mut response = (status, reply.body).into_response();
            response.headers_mut().extend(reply.headers);
            response
        }
        Err(EngineError::Shed { .. }) => overloaded(),
        Err(EngineError::UnknownPlan(plan)) => {
            tracing::error!(%plan, "route names a plan that is no longer loaded");
            (StatusCode::NOT_FOUND, "plan not loaded").into_response()
        }
        Err(e) => {
            tracing::error!(error = %e, "request failed without a reply");
            (StatusCode::INTERNAL_SERVER_ERROR, "internal error").into_response()
        }
    }
}

/// Serve one HTTP connection over any byte stream, without admission
/// control, with 1 s timeouts: HTTP/1.1 only, or HTTP/1.1 and h2c with
/// `http2`, as a listener's `http2` setting. For fuzzing; servers use the
/// listeners configured in `server.toml`.
#[doc(hidden)]
pub async fn serve_stream<IO>(stream: IO, engine: Arc<Engine>, routes: &BTreeMap<String, String>, http2: bool)
where
    IO: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Unpin + 'static,
{
    let timeouts = crate::http_serve::Timeouts {
        header_read: std::time::Duration::from_secs(1),
        idle: std::time::Duration::from_secs(1),
    };
    let versions = if http2 { crate::http_serve::Versions::Both } else { crate::http_serve::Versions::Http1 };
    crate::http_serve::serve_stream(stream, router(engine, routes), versions, timeouts).await;
}
