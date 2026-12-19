//! Batch mode: one run of a called plan per batch of records. The plan's
//! only input is `records`, a `Vec<KafkaRecord>`; it may aggregate them, or
//! run each through a `for_each` first.

use std::sync::Arc;

use bytes::Bytes;
use forkline_core::{ErrorKind, Protocol, RequestEnv, Value};
use forkline_engine::{Engine, EngineError};
use tracing::Instrument;

use crate::lane::{Outcome, Received};
use crate::metrics;
use crate::source::{Shared, failed};

/// One record of a batch: what a batch plan's modules read from `records`.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct KafkaRecord {
    /// Topic.
    pub topic: Arc<str>,
    /// Partition.
    pub partition: i32,
    /// Offset within the partition.
    pub offset: i64,
    /// The record's key, if it has one.
    pub key: Option<Bytes>,
    /// The record's value; `None` for a tombstone.
    pub value: Option<Bytes>,
    /// The record's headers, in order; a header may have no value.
    pub headers: Vec<(String, Option<Bytes>)>,
    /// Milliseconds since the Unix epoch, if the record has a timestamp.
    pub timestamp: Option<i64>,
}

impl KafkaRecord {
    /// A record of `topic` at `partition` and `offset`, with `value` and
    /// nothing else; for tests.
    pub fn new(topic: &str, partition: i32, offset: i64, value: impl Into<Bytes>) -> Self {
        Self {
            topic: Arc::from(topic),
            partition,
            offset,
            key: None,
            value: Some(value.into()),
            headers: Vec::new(),
            timestamp: None,
        }
    }
}

/// The input a batch plan takes.
pub(crate) const INPUT: &str = "records";

/// Whether `plan` can run batches: a called plan whose one input is
/// `records: Vec<KafkaRecord>`.
pub(crate) fn check_plan(engine: &Engine, plan: &str) -> Result<(), String> {
    let snapshot = engine.snapshot();
    let Some(exec) = snapshot.plans.get(plan) else { return Err(format!("unknown plan `{plan}`")) };
    let compiled = &exec.compiled;
    let names: Vec<&str> = compiled.inputs.iter().map(|(k, _)| &**k).collect();
    if names != [INPUT] {
        return Err(format!(
            "plan `{plan}` takes inputs {names:?}; a batch plan takes one, `{INPUT}` (a `Vec<KafkaRecord>`)"
        ));
    }
    let info = compiled.inputs.first().and_then(|&(_, slot)| compiled.keys.info(slot));
    match info {
        Some(info) if info.type_id == std::any::TypeId::of::<Vec<KafkaRecord>>() => Ok(()),
        Some(info) => Err(format!(
            "plan `{plan}`: `{INPUT}` is `{}`; a batch plan reads it as `Vec<forkline_kafka::KafkaRecord>`",
            info.type_name
        )),
        None => Err(format!("plan `{plan}`: `{INPUT}` has no type")),
    }
}

/// Run one batch, retrying the whole batch when it fails; after the last
/// attempt, every record goes to the dead-letter topic, or the partition
/// stops.
pub(crate) async fn handle(shared: &Arc<Shared>, topic: &str, partition: i32, work: Vec<Received>) -> Outcome {
    let group = &shared.config.group;
    let Some(plan) = shared.routes.get(topic) else {
        return Outcome::Stop(format!("no plan for topic `{topic}`"));
    };
    let topic_name: Arc<str> = Arc::from(topic);
    let records: Vec<KafkaRecord> = work
        .iter()
        .map(|r| KafkaRecord {
            topic: topic_name.clone(),
            partition,
            offset: r.offset,
            key: r.key.clone(),
            value: r.value.clone(),
            headers: r.headers.clone(),
            timestamp: r.timestamp,
        })
        .collect();
    let records: Value = Arc::new(records);
    let retry = shared.config.retry;
    let mut failure = (ErrorKind::Internal, String::new());
    for attempt in 1..=retry.attempts {
        if attempt > 1 {
            metrics::retry(group, topic);
            tokio::time::sleep(retry.backoff(attempt - 1)).await;
        }
        let mut env = RequestEnv::new(Protocol::Kafka, tokio::time::Instant::now());
        env.route = topic.to_owned();
        let span = forkline_server::telemetry::inbound_span("kafka", &env.metadata);
        let started = std::time::Instant::now();
        let result =
            shared.engine.call_with_env(plan, vec![(INPUT.to_owned(), records.clone())], env).instrument(span).await;
        metrics::batch(group, topic, work.len(), started.elapsed());
        match result {
            Ok(_) => {
                metrics::record(group, topic, "ok", work.len());
                return Outcome::Done;
            }
            Err(EngineError::Failed { error, .. }) => {
                let bad = error.kind == ErrorKind::BadRequest;
                failure = (error.kind, format!("node `{}`: {}", error.node, error.message));
                if bad {
                    break;
                }
            }
            Err(e) => failure = (ErrorKind::Internal, e.to_string()),
        }
    }
    failed(shared, topic, partition, &work, plan, failure).await
}
