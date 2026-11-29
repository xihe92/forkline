//! Engine metrics on the official Prometheus client (`prometheus-client`).
//!
//! The metric families are process-wide statics: recording works whether or
//! not anything exports them, and a server adds them to its registry with
//! [`register`]. Label values are bound once per plan load, so recording on
//! the request path is a few atomic operations with no label lookups.

use std::sync::LazyLock;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

pub use forkline_core::DURATION_BUCKETS;
use forkline_core::{Durations, DurationsSnapshot, ErrorKind, Reply, Status};
use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::registry::Registry;

use crate::EngineError;

type Histograms<L> = Family<L, Durations>;

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct RequestLabels {
    plan: String,
    outcome: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct PlanLabels {
    plan: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct NodeLabels {
    plan: String,
    node: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct NodeErrorLabels {
    plan: String,
    node: String,
    kind: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct ConflictLabels {
    plan: String,
    node: String,
    key: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct ResultLabels {
    result: &'static str,
}

struct EngineMetrics {
    requests: Family<RequestLabels, Counter>,
    request_duration: Histograms<PlanLabels>,
    node_duration: Histograms<NodeLabels>,
    node_in_flight: Family<NodeLabels, Gauge>,
    node_errors: Family<NodeErrorLabels, Counter>,
    node_slow_polls: Family<NodeLabels, Counter>,
    merge_conflicts: Family<ConflictLabels, Counter>,
    reloads: Family<ResultLabels, Counter>,
    snapshot_version: Gauge,
}

static METRICS: LazyLock<EngineMetrics> = LazyLock::new(|| EngineMetrics {
    requests: Family::default(),
    request_duration: Family::default(),
    node_duration: Family::default(),
    node_in_flight: Family::default(),
    node_errors: Family::default(),
    node_slow_polls: Family::default(),
    merge_conflicts: Family::default(),
    reloads: Family::default(),
    snapshot_version: Gauge::default(),
});

/// Add the engine's metrics to `registry`.
pub fn register(registry: &mut Registry) {
    let m = &*METRICS;
    registry.register("forkline_requests", "Requests by plan and outcome", m.requests.clone());
    registry.register(
        "forkline_request_duration_seconds",
        "Request duration by plan, in seconds",
        m.request_duration.clone(),
    );
    registry.register(
        "forkline_node_duration_seconds",
        "Node duration by plan and node, in seconds",
        m.node_duration.clone(),
    );
    registry.register(
        "forkline_node_in_flight",
        "Requests inside each node now, by plan and node",
        m.node_in_flight.clone(),
    );
    registry.register("forkline_node_errors", "Node failures by plan, node and kind", m.node_errors.clone());
    registry.register(
        "forkline_node_slow_polls",
        "Polls that held a worker thread longer than the slow-poll threshold, by plan and node",
        m.node_slow_polls.clone(),
    );
    registry.register(
        "forkline_merge_conflicts",
        "Keys changed on several paths and not resolved by the join",
        m.merge_conflicts.clone(),
    );
    registry.register("forkline_reloads", "Snapshot loads by result", m.reloads.clone());
    registry.register(
        "forkline_snapshot_version",
        "Version of the snapshot serving requests",
        m.snapshot_version.clone(),
    );
}

pub(crate) fn node_error(plan: &str, node: &str, kind: ErrorKind) {
    METRICS
        .node_errors
        .get_or_create(&NodeErrorLabels { plan: plan.to_owned(), node: node.to_owned(), kind: kind.as_str() })
        .inc();
}

pub(crate) fn merge_conflict(plan: &str, node: &str, key: &str) {
    METRICS
        .merge_conflicts
        .get_or_create(&ConflictLabels { plan: plan.to_owned(), node: node.to_owned(), key: key.to_owned() })
        .inc();
}

pub(crate) fn reload(result: &'static str) {
    METRICS.reloads.get_or_create(&ResultLabels { result }).inc();
}

pub(crate) fn snapshot_version(version: u64) {
    METRICS.snapshot_version.set(i64::try_from(version).unwrap_or(i64::MAX));
}

/// How a request ended, for `forkline_requests_total{outcome}`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
    Ok,
    Error,
    BadRequest,
    Deadline,
    Shed,
}

impl Outcome {
    const ALL: [Outcome; 5] = [Outcome::Ok, Outcome::Error, Outcome::BadRequest, Outcome::Deadline, Outcome::Shed];

    fn label(self) -> &'static str {
        match self {
            Outcome::Ok => "ok",
            Outcome::Error => "error",
            Outcome::BadRequest => "bad_request",
            Outcome::Deadline => "deadline",
            Outcome::Shed => "shed",
        }
    }

    pub(crate) fn of(result: &Result<Reply, EngineError>) -> Self {
        match result {
            Ok(reply) => match reply.status {
                Status::Ok => Outcome::Ok,
                Status::Error(ErrorKind::Deadline) => Outcome::Deadline,
                Status::Error(ErrorKind::BadRequest) => Outcome::BadRequest,
                Status::Error(_) => Outcome::Error,
            },
            Err(EngineError::Shed { .. }) => Outcome::Shed,
            Err(_) => Outcome::Error,
        }
    }
}

/// Handles for one plan, bound to its label values.
#[derive(Debug)]
pub(crate) struct PlanMetrics {
    plan: String,
    names: Vec<String>,
    requests: Vec<Counter>,
    duration: Durations,
    nodes: Vec<Durations>,
    in_flight: Vec<Gauge>,
    slow_polls: Vec<Counter>,
    /// When each node last logged a slow poll (ms since an epoch; 0: never).
    last_warned: Vec<AtomicU64>,
}

impl PlanMetrics {
    pub(crate) fn new(plan: &str, nodes: &[&str]) -> Self {
        let m = &*METRICS;
        let requests = Outcome::ALL
            .iter()
            .map(|o| m.requests.get_or_create(&RequestLabels { plan: plan.to_owned(), outcome: o.label() }).clone())
            .collect();
        let duration = m.request_duration.get_or_create(&PlanLabels { plan: plan.to_owned() }).clone();
        let label = |n: &&str| NodeLabels { plan: plan.to_owned(), node: (*n).to_owned() };
        let slow_polls = nodes.iter().map(|n| m.node_slow_polls.get_or_create(&label(n)).clone()).collect();
        let in_flight = nodes.iter().map(|n| m.node_in_flight.get_or_create(&label(n)).clone()).collect();
        let last_warned = nodes.iter().map(|_| AtomicU64::new(0)).collect();
        let names = nodes.iter().map(|n| (*n).to_owned()).collect();
        let nodes = nodes.iter().map(|n| m.node_duration.get_or_create(&label(n)).clone()).collect();
        Self { plan: plan.to_owned(), names, requests, duration, nodes, in_flight, slow_polls, last_warned }
    }

    /// Count a request inside node `id` until the guard drops: when the node
    /// returns, fails, panics or is cancelled.
    pub(crate) fn enter(&self, id: usize) -> InFlight<'_> {
        let gauge = self.in_flight.get(id);
        if let Some(g) = gauge {
            g.inc();
        }
        InFlight(gauge)
    }

    /// Running totals for the plan and each node, as `/metrics` has them.
    pub(crate) fn stats(&self) -> PlanStats {
        let m = &*METRICS;
        let requests = Outcome::ALL.iter().zip(&self.requests).map(|(o, c)| (o.label(), c.get())).collect();
        let nodes = self
            .names
            .iter()
            .enumerate()
            .map(|(i, name)| {
                let errors = ErrorKind::ALL
                    .iter()
                    .filter_map(|kind| {
                        let labels =
                            NodeErrorLabels { plan: self.plan.clone(), node: name.clone(), kind: kind.as_str() };
                        m.node_errors.get(&labels).map(|c| (kind.as_str(), c.get())).filter(|(_, n)| *n > 0)
                    })
                    .collect();
                NodeStats {
                    name: name.clone(),
                    duration: self.nodes.get(i).map(Durations::snapshot).unwrap_or_default(),
                    errors,
                    slow_polls: self.slow_polls.get(i).map_or(0, Counter::get),
                    in_flight: self.in_flight.get(i).map_or(0, Gauge::get),
                }
            })
            .collect();
        PlanStats { requests, duration: self.duration.snapshot(), nodes }
    }

    pub(crate) fn slow_poll(&self, id: usize) {
        if let Some(c) = self.slow_polls.get(id) {
            c.inc();
        }
    }

    pub(crate) fn last_warned(&self, id: usize) -> Option<&AtomicU64> {
        self.last_warned.get(id)
    }

    pub(crate) fn record(&self, outcome: Outcome, elapsed: Duration) {
        if let Some(c) = Outcome::ALL.iter().position(|o| *o == outcome).and_then(|i| self.requests.get(i)) {
            c.inc();
        }
        if outcome != Outcome::Shed {
            self.duration.observe(elapsed);
        }
    }

    pub(crate) fn node(&self, id: usize, elapsed: Duration) {
        if let Some(h) = self.nodes.get(id) {
            h.observe(elapsed);
        }
    }
}

/// Holds a node's in-flight count up while it lives.
#[derive(Debug)]
pub(crate) struct InFlight<'a>(Option<&'a Gauge>);

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        if let Some(g) = self.0 {
            g.dec();
        }
    }
}

/// Running totals for one plan, from the same counters `/metrics` exports.
/// They count from the process start and survive reloads, so a reader
/// works out rates from the difference between two readings.
#[derive(Clone, Debug, PartialEq)]
pub struct PlanStats {
    /// Requests by outcome: `ok`, `error`, `bad_request`, `deadline`, `shed`.
    pub requests: Vec<(&'static str, u64)>,
    /// Request durations.
    pub duration: DurationsSnapshot,
    /// One per node, in node-name order.
    pub nodes: Vec<NodeStats>,
}

/// Running totals for one node.
#[derive(Clone, Debug, PartialEq)]
pub struct NodeStats {
    /// Node name.
    pub name: String,
    /// Durations of the node's runs; its count is the node's calls.
    pub duration: DurationsSnapshot,
    /// Failures by error kind, only kinds seen at least once.
    pub errors: Vec<(&'static str, u64)>,
    /// Polls that held a worker thread past the slow-poll threshold.
    pub slow_polls: u64,
    /// Requests inside the node now.
    pub in_flight: i64,
}
