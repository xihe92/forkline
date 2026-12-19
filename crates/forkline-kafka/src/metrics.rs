//! The Kafka source's metrics.

use std::sync::LazyLock;
use std::time::Duration;

use forkline_core::Durations;
use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::metrics::histogram::Histogram;
use prometheus_client::registry::Registry;

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct RecordLabels {
    source: String,
    topic: String,
    outcome: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct TopicLabels {
    source: String,
    topic: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct PartitionLabels {
    source: String,
    topic: String,
    partition: i32,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct SourceLabels {
    source: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct CommitLabels {
    source: String,
    result: &'static str,
}

static RECORDS: LazyLock<Family<RecordLabels, Counter>> = LazyLock::new(Family::default);
static LAG: LazyLock<Family<PartitionLabels, Gauge>> = LazyLock::new(Family::default);
static IN_FLIGHT: LazyLock<Family<SourceLabels, Gauge>> = LazyLock::new(Family::default);
static PAUSED: LazyLock<Family<SourceLabels, Gauge>> = LazyLock::new(Family::default);
static RETRIES: LazyLock<Family<TopicLabels, Counter>> = LazyLock::new(Family::default);
static DEAD_LETTERS: LazyLock<Family<TopicLabels, Counter>> = LazyLock::new(Family::default);
static COMMITS: LazyLock<Family<CommitLabels, Counter>> = LazyLock::new(Family::default);
static REBALANCES: LazyLock<Family<SourceLabels, Counter>> = LazyLock::new(Family::default);
static BATCH_RECORDS: LazyLock<Family<TopicLabels, Histogram>> = LazyLock::new(|| {
    Family::new_with_constructor(|| {
        Histogram::new([1.0, 2.0, 5.0, 10.0, 20.0, 50.0, 100.0, 200.0, 500.0, 1000.0, 2000.0, 5000.0])
    })
});
static BATCH_SECONDS: LazyLock<Family<TopicLabels, Durations>> = LazyLock::new(Family::default);

/// Add the Kafka metrics to `registry`.
pub fn register(registry: &mut Registry) {
    registry.register(
        "forkline_kafka_records",
        "Records by source (consumer group), topic and outcome: ok, dead_letter or stopped",
        RECORDS.clone(),
    );
    registry.register(
        "forkline_kafka_lag",
        "Records not yet committed: the partition's high watermark less the group's committed offset",
        LAG.clone(),
    );
    registry.register("forkline_kafka_in_flight", "Records fetched and not finished", IN_FLIGHT.clone());
    registry.register(
        "forkline_kafka_paused_partitions",
        "Partitions paused, at max_in_flight or stopped",
        PAUSED.clone(),
    );
    registry.register("forkline_kafka_retries", "Retries of failed runs", RETRIES.clone());
    registry.register("forkline_kafka_dead_letters", "Records sent to the dead-letter topic", DEAD_LETTERS.clone());
    registry.register("forkline_kafka_commits", "Offset commits by result: ok or error", COMMITS.clone());
    registry.register("forkline_kafka_rebalances", "Rebalances this member took part in", REBALANCES.clone());
    registry.register("forkline_kafka_batch_records", "Records per batch, in batch mode", BATCH_RECORDS.clone());
    registry.register(
        "forkline_kafka_batch_duration_seconds",
        "Run time per batch, in batch mode, in seconds",
        BATCH_SECONDS.clone(),
    );
}

pub(crate) fn record(source: &str, topic: &str, outcome: &'static str, count: usize) {
    let labels = RecordLabels { source: source.to_owned(), topic: topic.to_owned(), outcome };
    RECORDS.get_or_create(&labels).inc_by(count as u64);
}

pub(crate) fn retry(source: &str, topic: &str) {
    RETRIES.get_or_create(&TopicLabels { source: source.to_owned(), topic: topic.to_owned() }).inc();
}

pub(crate) fn dead_letter(source: &str, topic: &str, count: usize) {
    let labels = TopicLabels { source: source.to_owned(), topic: topic.to_owned() };
    DEAD_LETTERS.get_or_create(&labels).inc_by(count as u64);
}

pub(crate) fn commit(source: &str, ok: bool) {
    let labels = CommitLabels { source: source.to_owned(), result: if ok { "ok" } else { "error" } };
    COMMITS.get_or_create(&labels).inc();
}

pub(crate) fn rebalance(source: &str) {
    REBALANCES.get_or_create(&SourceLabels { source: source.to_owned() }).inc();
}

pub(crate) fn lag(source: &str, topic: &str, partition: i32, lag: i64) {
    let labels = PartitionLabels { source: source.to_owned(), topic: topic.to_owned(), partition };
    LAG.get_or_create(&labels).set(lag);
}

pub(crate) fn forget_partition(source: &str, topic: &str, partition: i32) {
    LAG.remove(&PartitionLabels { source: source.to_owned(), topic: topic.to_owned(), partition });
}

pub(crate) fn levels(source: &str, in_flight: usize, paused: usize) {
    let labels = SourceLabels { source: source.to_owned() };
    IN_FLIGHT.get_or_create(&labels).set(i64::try_from(in_flight).unwrap_or(i64::MAX));
    PAUSED.get_or_create(&labels).set(i64::try_from(paused).unwrap_or(i64::MAX));
}

#[allow(dead_code, reason = "batch mode comes next")]
pub(crate) fn batch(source: &str, topic: &str, records: usize, took: Duration) {
    let labels = TopicLabels { source: source.to_owned(), topic: topic.to_owned() };
    BATCH_RECORDS.get_or_create(&labels).observe(records as f64);
    BATCH_SECONDS.get_or_create(&labels).observe(took);
}
