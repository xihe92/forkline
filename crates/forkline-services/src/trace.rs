//! Trace-context forwarding and per-service call timing.

use std::sync::LazyLock;
use std::time::Duration;

use forkline_core::{Ctx, Durations, DurationsSnapshot};
use http::HeaderMap;
use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::registry::Registry;

/// Headers carrying W3C trace context.
const TRACE_HEADERS: [&str; 2] = ["traceparent", "tracestate"];

/// Copy the inbound W3C trace-context headers onto an outbound request,
/// unless the module already set them.
pub(crate) fn forward(cx: &Ctx, headers: &mut HeaderMap) {
    for name in TRACE_HEADERS {
        if headers.contains_key(name) {
            continue;
        }
        if let Some(value) = cx.env().metadata.get(name) {
            headers.insert(name, value.clone());
        }
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct CallLabels {
    service: String,
    outcome: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct ServiceLabels {
    service: String,
}

/// Call durations, in seconds: 0.5 ms to 10 s.
static CALLS: LazyLock<Family<CallLabels, Durations>> = LazyLock::new(Family::default);
static WAITING: LazyLock<Family<ServiceLabels, Gauge>> = LazyLock::new(Family::default);
static BREAKER_OPEN: LazyLock<Family<ServiceLabels, Gauge>> = LazyLock::new(Family::default);

/// Add the service-call metrics to `registry`.
pub fn register(registry: &mut Registry) {
    registry.register(
        "forkline_service_call_duration_seconds",
        "Service call duration by service and outcome, in seconds",
        CALLS.clone(),
    );
    registry.register(
        "forkline_service_waiting",
        "Calls waiting for a slot under the service's concurrency_limit",
        WAITING.clone(),
    );
    registry.register(
        "forkline_service_breaker_open",
        "1 while the service's circuit breaker is open or trying a call, else 0",
        BREAKER_OPEN.clone(),
    );
}

/// `forkline_service_waiting{service}`.
pub(crate) fn waiting(service: &str) -> Gauge {
    WAITING.get_or_create(&ServiceLabels { service: service.to_owned() }).clone()
}

/// `forkline_service_breaker_open{service}`.
pub(crate) fn breaker_open(service: &str) -> Gauge {
    BREAKER_OPEN.get_or_create(&ServiceLabels { service: service.to_owned() }).clone()
}

/// Running totals for one service, from the counters `/metrics` exports.
#[derive(Clone, Debug, PartialEq)]
pub struct ServiceStats {
    /// Durations of calls that succeeded.
    pub ok: DurationsSnapshot,
    /// Durations of calls that failed.
    pub error: DurationsSnapshot,
    /// Calls waiting at the concurrency limit now.
    pub waiting: i64,
    /// The circuit breaker is open or trying a call.
    pub breaker_open: bool,
}

/// Running totals for the service `name`, or `None` if no client by that
/// name has been built.
pub fn stats(name: &str) -> Option<ServiceStats> {
    let call = |outcome| CALLS.get(&CallLabels { service: name.to_owned(), outcome }).map(|d| d.snapshot());
    let (ok, error) = (call("ok"), call("error"));
    if ok.is_none() && error.is_none() {
        return None;
    }
    let label = ServiceLabels { service: name.to_owned() };
    Some(ServiceStats {
        ok: ok.unwrap_or_default(),
        error: error.unwrap_or_default(),
        waiting: WAITING.get(&label).map_or(0, |g| g.get()),
        breaker_open: BREAKER_OPEN.get(&label).is_some_and(|g| g.get() > 0),
    })
}

/// `forkline_service_call_duration_seconds{service, outcome}` handles, bound once per client.
#[derive(Clone, Debug)]
pub(crate) struct CallTimings {
    ok: Durations,
    error: Durations,
}

impl CallTimings {
    pub(crate) fn new(service: &str) -> Self {
        let get = |outcome| CALLS.get_or_create(&CallLabels { service: service.to_owned(), outcome }).clone();
        Self { ok: get("ok"), error: get("error") }
    }

    pub(crate) fn record(&self, ok: bool, elapsed: Duration) {
        if ok { &self.ok } else { &self.error }.observe(elapsed);
    }
}
