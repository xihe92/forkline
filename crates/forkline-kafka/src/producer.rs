//! The `kafka` service kind, and the modules that use it.

use std::collections::BTreeMap;
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use forkline_core::{
    Build, BuildContext, BuildError, Ctx, Empty, Encode, ErrorKind, Module, NoConfig, NodeError, Reply, ServiceRegistry,
};
use forkline_services::ServiceConfig;
use rdkafka::ClientConfig;
use rdkafka::message::{Header, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use serde::Deserialize;

/// `services.toml` settings for `kind = "kafka"`.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProducerSettings {
    /// Bootstrap brokers, `host:port,host:port`.
    pub brokers: String,
    /// Producers to spread records over, each with its own connections.
    /// One librdkafka producer takes a lock per record, so a few spread the
    /// load (default 4).
    #[serde(default = "default_producers")]
    pub producers: usize,
    /// More librdkafka producer settings, passed as they are. Defaults:
    /// `acks = "all"`, `enable.idempotence = "true"`.
    #[serde(default)]
    pub client: BTreeMap<String, String>,
}

fn default_producers() -> usize {
    4
}

/// Where a published record went.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Delivered {
    /// Partition.
    pub partition: i32,
    /// Offset; `-1` when the record was sent without waiting.
    pub offset: i64,
}

/// A Kafka producer service: what `kind = "kafka"` builds, under the
/// service's name. Records with a key always go through the same producer,
/// so per-key order holds; records without one are spread round robin.
#[derive(Clone)]
pub struct KafkaProducer {
    name: Arc<str>,
    producers: Arc<[FutureProducer]>,
    next: Arc<AtomicUsize>,
}

impl std::fmt::Debug for KafkaProducer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaProducer").field("name", &self.name).field("producers", &self.producers.len()).finish()
    }
}

/// How long a send may wait for room in librdkafka's queue.
const QUEUE_TIMEOUT: Duration = Duration::from_secs(5);

impl KafkaProducer {
    /// Producers for `settings`.
    pub fn new(name: &str, settings: &ProducerSettings) -> Result<Self, String> {
        let mut config = ClientConfig::new();
        config.set("bootstrap.servers", &settings.brokers).set("acks", "all").set("enable.idempotence", "true");
        for (k, v) in &settings.client {
            config.set(k, v);
        }
        let count = settings.producers.max(1);
        let producers: Vec<FutureProducer> = (0..count)
            .map(|_| config.create::<FutureProducer>())
            .collect::<Result<_, _>>()
            .map_err(|e| format!("cannot create the producer: {e}"))?;
        Ok(Self { name: Arc::from(name), producers: producers.into(), next: Arc::new(AtomicUsize::new(0)) })
    }

    /// Send one record to `topic`. With `wait`, it returns once the broker
    /// acknowledged it (with the cluster's `acks`); without, once librdkafka
    /// queued it.
    pub async fn send(
        &self,
        topic: &str,
        key: Option<&[u8]>,
        value: Option<&[u8]>,
        headers: &[(String, Option<Bytes>)],
        wait: bool,
    ) -> Result<Delivered, NodeError> {
        let producer = &self.producers[self.pick(key)];
        let mut owned = OwnedHeaders::new_with_capacity(headers.len());
        for (k, v) in headers {
            owned = owned.insert(Header { key: k, value: v.as_deref() });
        }
        let mut record = FutureRecord::<[u8], [u8]>::to(topic).headers(owned);
        if let Some(key) = key {
            record = record.key(key);
        }
        if let Some(value) = value {
            record = record.payload(value);
        }
        let fail = |e: rdkafka::error::KafkaError| {
            NodeError::new(ErrorKind::Module, format!("kafka `{}`: sending to `{topic}` failed: {e}", self.name))
        };
        if !wait {
            producer.send_result(record).map_err(|(e, _)| fail(e))?;
            return Ok(Delivered { partition: -1, offset: -1 });
        }
        let delivery = producer.send(record, QUEUE_TIMEOUT).await.map_err(|(e, _)| fail(e))?;
        Ok(Delivered { partition: delivery.partition, offset: delivery.offset })
    }

    /// Wait up to `timeout` for every queued record to be sent.
    pub fn flush(&self, timeout: Duration) {
        for p in self.producers.iter() {
            let _ = p.flush(timeout);
        }
    }

    fn pick(&self, key: Option<&[u8]>) -> usize {
        let n = self.producers.len().max(1);
        match key {
            Some(key) => {
                let mut h = std::collections::hash_map::DefaultHasher::new();
                key.hash(&mut h);
                usize::try_from(h.finish() % n as u64).unwrap_or(0)
            }
            None => self.next.fetch_add(1, Ordering::Relaxed) % n,
        }
    }
}

/// The `kafka` service kind, for
/// `ServiceKinds::default().register("kafka", forkline_kafka::producer)`.
pub fn producer(name: &str, config: &ServiceConfig, registry: &mut ServiceRegistry) -> Result<(), String> {
    let settings: ProducerSettings = config.settings()?;
    if settings.brokers.trim().is_empty() {
        return Err("`brokers` is empty".into());
    }
    registry.insert(name, KafkaProducer::new(name, &settings)?);
    Ok(())
}

/// Settings of a [`Publish`] node.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublishConfig {
    /// The `kind = "kafka"` service to send with.
    pub service: String,
    /// The topic.
    pub topic: String,
    /// Wait for the broker's acknowledgement (default). A Kafka source then
    /// commits a record's offset only once what its plan published is safe.
    #[serde(default = "yes")]
    pub wait: bool,
}

fn yes() -> bool {
    true
}

forkline_macros::interface! {
    #[forkline(crate = forkline_core)]
    /// What [`Publish`] sends: `value`, with `key` and `headers` if present.
    pub struct PublishIo {
        read value:   Bytes,
        read key:     Option<Bytes>,
        read headers: Option<Vec<(String, Option<Bytes>)>>,
    }
}

/// Sends `value` (with `key` and `headers`, if present) to its topic. Rename
/// the keys to send others: `rename = { value = "receipt" }`. To send to
/// several topics, fork to several `Publish` nodes; to choose one, branch.
#[derive(Debug)]
pub struct Publish {
    producer: KafkaProducer,
    topic: String,
    wait: bool,
}

impl Build for Publish {
    type Config = PublishConfig;
    fn build_with(config: PublishConfig, cx: &BuildContext<'_>) -> Result<Self, BuildError> {
        let producer = cx.service::<KafkaProducer>(&config.service)?;
        Ok(Self { producer, topic: config.topic, wait: config.wait })
    }
}

impl Module for Publish {
    type Io<'a> = PublishIo<'a>;
    async fn call(&self, _cx: &Ctx, io: PublishIo<'_>) -> Result<(), NodeError> {
        let headers = io.headers().cloned().unwrap_or_default();
        self.producer.send(&self.topic, io.key().map(|k| &k[..]), Some(io.value()), &headers, self.wait).await?;
        Ok(())
    }
}

/// An encode node for plans that a Kafka source runs: it answers with an
/// empty success, which counts the record as done.
#[derive(Debug)]
pub struct Ack;

impl Build for Ack {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}

impl Encode for Ack {
    type Io<'a> = Empty<'a>;
    fn encode(&self, _cx: &Ctx, _io: Empty<'_>) -> Result<Reply, NodeError> {
        Ok(Reply::ok(Bytes::new()))
    }
}
