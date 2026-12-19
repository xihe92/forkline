//! The admin listener: health, readiness, metrics, snapshot info, reload and
//! rollback. Bind it to a private address; it also checks an IP allowlist.
//!
//! It runs on its own Tokio runtime (`forkline-admin` threads), so admin work
//! never takes time from traffic and probes answer while traffic is
//! overloaded. Work whose cost grows with the data, such as encoding
//! `/metrics`, runs on that runtime's bounded blocking pool. Reload and
//! rollback go back to the main runtime: building a snapshot creates service
//! clients, and some start their background task on the runtime that builds
//! them.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use axum::Router;
use axum::extract::{ConnectInfo, Path, Request, State};
use axum::http::StatusCode;
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use bytes::Bytes;
use forkline_engine::Engine;
use forkline_plan::{DescribeOptions, PlanDescription, describe};
use prometheus_client::registry::Registry as MetricsRegistry;
use serde::Serialize;
use serde_json::json;

/// Rebuilds the snapshot from the config files and swaps it in; returns the new version.
pub type Reloader = Arc<dyn Fn() -> Result<u64, String> + Send + Sync>;

#[derive(Clone)]
pub(crate) struct AdminState {
    /// The runtime that serves traffic.
    pub(crate) main: tokio::runtime::Handle,
    pub(crate) engine: Arc<Engine>,
    pub(crate) reloader: Option<Reloader>,
    pub(crate) metrics: Option<Arc<MetricsRegistry>>,
    pub(crate) ready: Arc<AtomicBool>,
    pub(crate) allow: Arc<Vec<crate::allow::Network>>,
    /// Include node `config` tables in plan descriptions.
    pub(crate) show_config: bool,
    /// Plan descriptions as JSON, built once per snapshot.
    pub(crate) described: Arc<Mutex<Described>>,
    /// Metric labels of the traffic listeners, for the page's totals.
    pub(crate) listeners: Arc<Vec<String>>,
    /// Admin requests that may run at once; probes don't take one.
    pub(crate) slots: Arc<tokio::sync::Semaphore>,
    /// Sources besides the listeners, for readiness and `/admin/sources`.
    pub(crate) sources: crate::source::Running,
}

/// Admin requests other than the probes that may run at once; the rest
/// wait, so a script flooding the admin server can't take all its threads.
pub(crate) const MAX_ADMIN_REQUESTS: usize = 4;

/// Plans with more nodes than this get the JSON description only: laying
/// out a larger graph would take too long for a page.
pub(crate) const MAX_GRAPH_NODES: usize = 500;

/// JSON built from one snapshot, kept until the snapshot changes.
#[derive(Default)]
pub(crate) struct Described {
    version: u64,
    list: Option<Bytes>,
    plans: HashMap<String, Bytes>,
    pages: HashMap<String, Bytes>,
    index: Option<Bytes>,
}

impl Described {
    /// The cache for `version`, emptied if it held an older snapshot's JSON.
    fn at(&mut self, version: u64) -> &mut Self {
        if self.version != version {
            *self = Self { version, ..Self::default() };
        }
        self
    }
}

/// Parse allowlist entries (networks or single addresses). Validation has
/// already rejected bad ones; any that slip through are skipped.
pub(crate) fn parse_allow(entries: &[String]) -> Vec<crate::allow::Network> {
    entries.iter().filter_map(|e| e.parse().ok()).collect()
}

pub(crate) fn router(state: AdminState) -> Router {
    // Probes never wait behind other admin requests.
    let probes = Router::new().route("/healthz", get(|| async { "ok" })).route("/readyz", get(readyz));
    let capped = Router::new()
        .route("/metrics", get(metrics))
        .route("/admin/", get(index))
        .route("/admin/snapshot", get(snapshot))
        .route("/admin/plans", get(plans))
        .route("/admin/plans/{name}", get(plan))
        .route("/admin/plans/{name}/graph", get(graph_page))
        .route("/admin/plans/{name}/stats", get(stats))
        .route("/admin/assets/graph.js", get(graph_script))
        .route("/admin/sources", get(sources))
        .route("/admin/reload", post(reload))
        .route("/admin/rollback", post(rollback))
        .layer(middleware::from_fn_with_state(state.clone(), cap));
    probes.merge(capped).layer(middleware::from_fn_with_state(state.clone(), allowlist)).with_state(state)
}

async fn cap(State(state): State<AdminState>, req: Request, next: Next) -> Response {
    match state.slots.acquire().await {
        Ok(_slot) => next.run(req).await,
        Err(_) => (StatusCode::SERVICE_UNAVAILABLE, "shutting down").into_response(),
    }
}

async fn allowlist(
    State(state): State<AdminState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    req: Request,
    next: Next,
) -> Response {
    let ip = peer.ip().to_canonical();
    if state.allow.iter().any(|net| net.contains(ip)) {
        next.run(req).await
    } else {
        tracing::warn!(%peer, "admin request from a disallowed address");
        (StatusCode::FORBIDDEN, "forbidden").into_response()
    }
}

async fn readyz(State(state): State<AdminState>) -> Response {
    if !state.ready.load(Ordering::Acquire) {
        return (StatusCode::SERVICE_UNAVAILABLE, "shutting down").into_response();
    }
    let problems: Vec<String> = state.sources.iter().flat_map(|s| s.problems()).collect();
    if problems.is_empty() {
        (StatusCode::OK, "ready").into_response()
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, problems.join("\n")).into_response()
    }
}

/// Every source's state, as a JSON array.
async fn sources(State(state): State<AdminState>) -> Response {
    let list: Vec<serde_json::Value> = state.sources.iter().map(|s| s.describe()).collect();
    axum::Json(list).into_response()
}

async fn metrics(State(state): State<AdminState>) -> Response {
    let Some(registry) = state.metrics.clone() else {
        return (StatusCode::NOT_FOUND, "metrics are not enabled").into_response();
    };
    // The cost grows with the number of metrics and label sets, so it runs on
    // the admin runtime's blocking pool, never on an admin worker thread.
    let encoded = tokio::task::spawn_blocking(move || {
        let mut body = String::new();
        prometheus_client::encoding::text::encode(&mut body, &registry).map(|()| body)
    })
    .await;
    match encoded {
        Ok(Ok(body)) => {
            ([(axum::http::header::CONTENT_TYPE, "application/openmetrics-text; version=1.0.0; charset=utf-8")], body)
                .into_response()
        }
        Ok(Err(e)) => (StatusCode::INTERNAL_SERVER_ERROR, format!("cannot encode metrics: {e}")).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, format!("cannot encode metrics: {e}")).into_response(),
    }
}

async fn snapshot(State(state): State<AdminState>) -> Response {
    let s = state.engine.snapshot();
    let services: Vec<_> = s.services.iter().map(|(name, ty)| json!({ "name": name, "type": ty })).collect();
    axum::Json(json!({
        "version": s.version,
        "config_hash": format!("{:016x}", s.config_hash),
        "plans": s.plans.keys().collect::<Vec<_>>(),
        "services": services,
        "history": state.engine.history(),
    }))
    .into_response()
}

/// One plan's description, with the snapshot version it came from.
#[derive(Serialize)]
struct Versioned<'a> {
    version: u64,
    #[serde(flatten)]
    plan: &'a PlanDescription,
}

fn json_bytes(bytes: Bytes) -> Response {
    ([(axum::http::header::CONTENT_TYPE, "application/json")], bytes).into_response()
}

async fn plans(State(state): State<AdminState>) -> Response {
    let snapshot = state.engine.snapshot();
    if let Some(bytes) = lock(&state.described).at(snapshot.version).list.clone() {
        return json_bytes(bytes);
    }
    let list: Vec<_> = snapshot
        .plans
        .values()
        .map(|p| {
            json!({
                "name": &*p.compiled.name,
                "nodes": p.compiled.nodes.len(),
                "time_budget_ms": u64::try_from(p.compiled.time_budget.as_millis()).unwrap_or(u64::MAX),
            })
        })
        .collect();
    let bytes = Bytes::from(json!({ "version": snapshot.version, "plans": list }).to_string());
    lock(&state.described).at(snapshot.version).list = Some(bytes.clone());
    json_bytes(bytes)
}

async fn plan(State(state): State<AdminState>, Path(name): Path<String>) -> Response {
    let snapshot = state.engine.snapshot();
    if let Some(bytes) = lock(&state.described).at(snapshot.version).plans.get(&name).cloned() {
        return json_bytes(bytes);
    }
    let Some(exec) = snapshot.plans.get(&name).cloned() else {
        return (StatusCode::NOT_FOUND, axum::Json(json!({ "error": format!("no plan `{name}`") }))).into_response();
    };
    // The cost grows with the plan's size: off the admin worker threads.
    let (version, options) = (snapshot.version, DescribeOptions { show_config: state.show_config });
    let built = tokio::task::spawn_blocking(move || {
        let plan = describe(&exec.compiled, options);
        serde_json::to_vec(&Versioned { version, plan: &plan }).map(Bytes::from)
    })
    .await;
    match built {
        Ok(Ok(bytes)) => {
            lock(&state.described).at(version).plans.insert(name, bytes.clone());
            json_bytes(bytes)
        }
        Ok(Err(e)) => (StatusCode::INTERNAL_SERVER_ERROR, format!("cannot describe the plan: {e}")).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, format!("cannot describe the plan: {e}")).into_response(),
    }
}

/// The page's script; the page loads it from here, so its content security
/// policy can forbid inline scripts.
async fn graph_script() -> Response {
    (
        [
            (axum::http::header::CONTENT_TYPE, "text/javascript; charset=utf-8"),
            (axum::http::header::CACHE_CONTROL, "no-cache"),
        ],
        include_str!("admin_page/graph.js"),
    )
        .into_response()
}

/// Headers on every page: nothing outside the admin server may be loaded,
/// and no other site may frame it.
fn page(bytes: Bytes) -> Response {
    (
        [
            (axum::http::header::CONTENT_TYPE, "text/html; charset=utf-8"),
            (
                axum::http::header::CONTENT_SECURITY_POLICY,
                "default-src 'none'; script-src 'self'; style-src 'unsafe-inline'; connect-src 'self'; \
                 img-src 'self' data:; base-uri 'none'; form-action 'none'; frame-ancestors 'none'",
            ),
            (axum::http::header::X_FRAME_OPTIONS, "DENY"),
            (axum::http::header::REFERRER_POLICY, "no-referrer"),
        ],
        bytes,
    )
        .into_response()
}

/// A plan name as one URL path segment.
fn url_segment(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for b in text.bytes() {
        if b.is_ascii_alphanumeric() || b"-_.~".contains(&b) {
            out.push(char::from(b));
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

fn escape_html(text: &str) -> String {
    text.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;").replace('"', "&quot;").replace('\'', "&#39;")
}

/// JSON for a script element: `<` is escaped so the text can't end the element.
fn script_json(value: &impl Serialize) -> String {
    serde_json::to_string(value).unwrap_or_else(|_| "null".into()).replace('<', "\\u003c")
}

async fn index(State(state): State<AdminState>) -> Response {
    let snapshot = state.engine.snapshot();
    if let Some(bytes) = lock(&state.described).at(snapshot.version).index.clone() {
        return page(bytes);
    }
    let mut rows = String::new();
    for (name, p) in snapshot.plans.iter() {
        let nodes = p.compiled.nodes.len();
        let link = if nodes > MAX_GRAPH_NODES {
            format!("{} <span class=\"muted\">(too large to draw; see the JSON)</span>", escape_html(name))
        } else {
            format!("<a href=\"plans/{}/graph\">{}</a>", url_segment(name), escape_html(name))
        };
        rows.push_str(&format!(
            "<tr><td>{link}</td><td>{nodes}</td><td>{} ms</td><td><a href=\"plans/{}\">JSON</a></td></tr>",
            p.compiled.time_budget.as_millis(),
            url_segment(name)
        ));
    }
    let html = include_str!("admin_page/index.html")
        .replace("{{version}}", &snapshot.version.to_string())
        .replace("{{rows}}", &rows);
    let bytes = Bytes::from(html);
    lock(&state.described).at(snapshot.version).index = Some(bytes.clone());
    page(bytes)
}

async fn graph_page(State(state): State<AdminState>, Path(name): Path<String>) -> Response {
    let snapshot = state.engine.snapshot();
    if let Some(bytes) = lock(&state.described).at(snapshot.version).pages.get(&name).cloned() {
        return page(bytes);
    }
    let Some(exec) = snapshot.plans.get(&name).cloned() else {
        return (StatusCode::NOT_FOUND, format!("no plan `{name}`")).into_response();
    };
    if exec.compiled.nodes.len() > MAX_GRAPH_NODES {
        let text = format!(
            "plan `{name}` has {} nodes, more than the {MAX_GRAPH_NODES} the page draws; see /admin/plans/{name}",
            exec.compiled.nodes.len()
        );
        return (StatusCode::UNPROCESSABLE_ENTITY, text).into_response();
    }
    // Layout cost grows with the plan: off the admin worker threads.
    let version = snapshot.version;
    let built = tokio::task::spawn_blocking(move || {
        let described = describe(&exec.compiled, DescribeOptions { show_config: false });
        let view = forkline_plan::GraphView::from_description(&described);
        let svg = forkline_plan::to_svg(&view, &forkline_plan::layout(&view));
        include_str!("admin_page/graph.html")
            .replace("{{title}}", &escape_html(&described.name))
            .replace("{{version}}", &version.to_string())
            .replace("{{budget}}", &described.time_budget_ms.to_string())
            .replace("{{svg}}", &svg)
            .replace("{{plan_json}}", &script_json(&described))
    })
    .await;
    match built {
        Ok(html) => {
            let bytes = Bytes::from(html);
            lock(&state.described).at(version).pages.insert(name, bytes.clone());
            page(bytes)
        }
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, format!("cannot draw the plan: {e}")).into_response(),
    }
}

fn durations_json(s: &forkline_core::DurationsSnapshot) -> serde_json::Value {
    json!({ "bounds": s.bounds, "buckets": s.buckets, "count": s.count, "sum": s.sum_seconds })
}

/// Running totals for one plan's nodes and what they use. The page polls it
/// and works out rates from the difference between readings; the server
/// keeps no history.
async fn stats(State(state): State<AdminState>, Path(name): Path<String>) -> Response {
    let snapshot = state.engine.snapshot();
    let (Some(exec), Some(totals)) = (snapshot.plans.get(&name), state.engine.plan_stats(&name)) else {
        return (StatusCode::NOT_FOUND, axum::Json(json!({ "error": format!("no plan `{name}`") }))).into_response();
    };
    let nodes: Vec<serde_json::Value> = totals
        .nodes
        .iter()
        .map(|n| {
            let compiled = exec.compiled.nodes.iter().find(|c| *c.name == *n.name);
            let resolved = compiled.map(|c| c.resolved.clone()).unwrap_or_default();
            let pools: Vec<_> = resolved
                .pools
                .iter()
                .filter_map(|p| forkline_core::pool::stats(p).map(|s| (p, s)))
                .map(|(p, s)| {
                    json!({ "name": p, "threads": s.threads, "queued": s.queued, "busy": s.busy,
                            "refused": s.refused, "wait": durations_json(&s.wait) })
                })
                .collect();
            let services: Vec<_> = resolved
                .services
                .iter()
                .filter_map(|svc| forkline_services::metrics::stats(svc).map(|s| (svc, s)))
                .map(|(svc, s)| {
                    json!({ "name": svc, "ok": durations_json(&s.ok), "error": durations_json(&s.error),
                            "waiting": s.waiting, "breaker_open": s.breaker_open })
                })
                .collect();
            let errors: serde_json::Map<String, serde_json::Value> =
                n.errors.iter().map(|(k, v)| ((*k).to_owned(), json!(v))).collect();
            json!({
                "name": n.name, "duration": durations_json(&n.duration), "errors": errors,
                "slow_polls": n.slow_polls, "in_flight": n.in_flight, "pools": pools, "services": services,
            })
        })
        .collect();
    let requests: serde_json::Map<String, serde_json::Value> =
        totals.requests.iter().map(|(k, v)| ((*k).to_owned(), json!(v))).collect();
    let (in_flight, refused) = crate::admission::totals(&state.listeners);
    let at_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
    axum::Json(json!({
        "version": snapshot.version, "plan": name, "at_ms": at_ms,
        "requests": requests, "duration": durations_json(&totals.duration),
        "listeners": { "in_flight": in_flight, "refused": refused },
        "nodes": nodes,
    }))
    .into_response()
}

/// The cache lock; a panic while it was held leaves nothing half-written
/// that matters, so a poisoned lock is used as is.
fn lock(m: &Mutex<Described>) -> std::sync::MutexGuard<'_, Described> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

async fn reload(State(state): State<AdminState>) -> Response {
    let Some(reloader) = state.reloader.clone() else {
        return (StatusCode::NOT_IMPLEMENTED, axum::Json(json!({ "error": "no reloader configured" }))).into_response();
    };
    // On the main runtime's blocking pool: see the module docs.
    match state.main.spawn_blocking(move || reloader()).await {
        Ok(Ok(version)) => axum::Json(json!({ "version": version })).into_response(),
        Ok(Err(e)) => {
            let errors: Vec<&str> = e.lines().collect();
            (StatusCode::BAD_REQUEST, axum::Json(json!({ "errors": errors }))).into_response()
        }
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, axum::Json(json!({ "errors": [e.to_string()] }))).into_response(),
    }
}

async fn rollback(State(state): State<AdminState>) -> Response {
    let engine = state.engine.clone();
    match state.main.spawn_blocking(move || engine.rollback()).await {
        Ok(Some(version)) => axum::Json(json!({ "version": version })).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, axum::Json(json!({ "errors": [e.to_string()] }))).into_response(),
        Ok(None) => (
            StatusCode::CONFLICT,
            axum::Json(json!({
                "error": "nothing to roll back to: no earlier snapshot, or it lacks a plan a listener serves"
            })),
        )
            .into_response(),
    }
}
