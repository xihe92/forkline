//! The `[[kafka]]` source: `consumers` consumer-group members per section
//! (one by default).
//!
//! Each assigned partition gets its own queue from librdkafka, split off
//! before the partition is assigned so none of its records reach the shared
//! queue, and its own lane (see [`crate::lane`]). The group's events and
//! rebalances are served on a thread of their own, so a revoke can wait for
//! the partition's runs to finish, then commit, before the partition moves.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

use bytes::Bytes;
use forkline_core::node::BoxFuture;
use forkline_core::{ErrorKind, KafkaMeta, Protocol, RequestEnv, Status};
use forkline_engine::{Engine, Request};
use forkline_server::source::{RunningSource, Source};
use rdkafka::consumer::stream_consumer::StreamPartitionQueue;
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer, ConsumerContext, Rebalance, StreamConsumer};
use rdkafka::error::KafkaResult;
use rdkafka::message::{BorrowedMessage, Headers, Message};
use rdkafka::{ClientConfig, ClientContext, Offset, Statistics, TopicPartitionList};
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

use crate::config::KafkaSourceConfig;
use crate::lane::{self, Flow, LaneConfig, LaneState, Outcome, Received};
use crate::metrics;
use crate::producer::KafkaProducer;

/// The Kafka source, for `App::source(forkline_kafka::source())`.
pub fn source() -> KafkaSource {
    KafkaSource
}

/// Reads the `[[kafka]]` sections of `server.toml`.
#[derive(Clone, Copy, Debug, Default)]
pub struct KafkaSource;

impl Source for KafkaSource {
    fn section(&self) -> &'static str {
        "kafka"
    }

    fn check(&self, section: &toml::Value, engine: &Engine) -> Result<Vec<String>, Vec<String>> {
        let configs = KafkaSourceConfig::parse_all(section)?;
        let mut problems = Vec::new();
        let mut plans = Vec::new();
        let mut groups = std::collections::BTreeSet::new();
        for config in &configs {
            problems.extend(config.problems());
            if !groups.insert(config.group.as_str()) {
                problems.push(format!(
                    "group `{}` is in two `[[kafka]]` sections; write one section, with `consumers` for more \
                     members",
                    config.group
                ));
            }
            for (topic, plan) in &config.routes {
                let at = format!("group `{}`, topic `{topic}`", config.group);
                if !engine.has_plan(plan) {
                    problems.push(format!("{at}: unknown plan `{plan}`"));
                    continue;
                }
                match (config.batch.is_some(), engine.has_called_plan(plan)) {
                    (false, true) => problems.push(format!(
                        "{at}: plan `{plan}` is a called plan; in record mode a source runs a served plan, from \
                         its decode node (in batch mode, a called plan)"
                    )),
                    (true, false) => problems.push(format!(
                        "{at}: plan `{plan}` is served; in batch mode a source runs a called plan with the input \
                         `records`"
                    )),
                    (true, true) => {
                        if let Err(e) = crate::batch::check_plan(engine, plan) {
                            problems.push(format!("{at}: {e}"));
                        }
                    }
                    (false, false) => {}
                }
                plans.push(plan.clone());
            }
        }
        if problems.is_empty() { Ok(plans) } else { Err(problems) }
    }

    fn register_metrics(&self, registry: &mut prometheus_client::registry::Registry) {
        metrics::register(registry);
    }

    fn start(&self, section: &toml::Value, engine: Arc<Engine>) -> Result<Arc<dyn RunningSource>, String> {
        let configs = KafkaSourceConfig::parse_all(section).map_err(|p| p.join("; "))?;
        let runtime = tokio::runtime::Handle::try_current().map_err(|e| e.to_string())?;
        let mut groups = Vec::new();
        for config in configs {
            let dead_letter = dead_letter_producer(&config)?;
            let levels: Arc<[Levels]> = (0..config.consumers.max(1)).map(|_| Levels::default()).collect();
            for member in 0..levels.len() {
                let parts = Parts { member, levels: levels.clone(), dead_letter: dead_letter.clone() };
                groups.push(Group::new(config.clone(), parts, engine.clone(), runtime.clone())?);
            }
        }
        Ok(Arc::new(Running { groups }))
    }
}

/// Every `[[kafka]]` section's members, started.
struct Running {
    groups: Vec<Group>,
}

impl RunningSource for Running {
    fn run(self: Arc<Self>, stop: CancellationToken, drain: Duration) -> BoxFuture<'static, Result<(), String>> {
        Box::pin(async move {
            let runs: Vec<_> = self.groups.iter().map(|g| g.clone().run(stop.clone(), drain)).collect();
            let results = futures_util::future::join_all(runs).await;
            results.into_iter().collect::<Result<Vec<()>, String>>().map(|_| ())
        })
    }

    fn problems(&self) -> Vec<String> {
        self.groups.iter().flat_map(Group::problems).collect()
    }

    fn describe(&self) -> serde_json::Value {
        serde_json::Value::Array(self.groups.iter().map(Group::describe).collect())
    }
}

type Kafka = StreamConsumer<GroupContext>;

/// One member of a `[[kafka]]` section: one consumer.
#[derive(Clone)]
struct Group {
    shared: Arc<Shared>,
    consumer: Arc<Kafka>,
}

/// What the group's partitions share: the lanes run on the main runtime,
/// the rebalance callbacks on the group's own thread.
pub(crate) struct Shared {
    pub(crate) config: KafkaSourceConfig,
    pub(crate) engine: Arc<Engine>,
    pub(crate) routes: BTreeMap<String, Arc<str>>,
    runtime: tokio::runtime::Handle,
    lanes: Mutex<BTreeMap<(String, i32), LaneHandle>>,
    consumer: OnceLock<Weak<Kafka>>,
    pub(crate) dead_letter: Option<KafkaProducer>,
    /// The drain timeout, in milliseconds, set when the server starts it.
    drain_ms: AtomicU64,
    /// The latest lag and prefetched bytes per partition, from librdkafka's
    /// statistics.
    lag: Mutex<BTreeMap<(String, i32), (i64, u64)>>,
    /// This member's place among its section's members.
    member: usize,
    /// Every member's levels, so the section's gauges show their sum.
    levels: Arc<[Levels]>,
}

/// One member's records in flight and partitions paused.
#[derive(Default)]
struct Levels {
    in_flight: AtomicUsize,
    paused: AtomicUsize,
}

/// What a section's members share, and which member this is.
struct Parts {
    member: usize,
    levels: Arc<[Levels]>,
    dead_letter: Option<KafkaProducer>,
}

/// The section's dead-letter producer, shared by its members.
fn dead_letter_producer(config: &KafkaSourceConfig) -> Result<Option<KafkaProducer>, String> {
    if config.dead_letter.is_none() {
        return Ok(None);
    }
    let client = config.client.iter().filter(|(k, _)| shared_setting(k)).map(|(k, v)| (k.clone(), v.clone()));
    let settings =
        crate::producer::ProducerSettings { brokers: config.brokers.clone(), producers: 1, client: client.collect() };
    KafkaProducer::new(&format!("{} dead letters", config.group), &settings).map(Some)
}

/// One assigned partition's lane.
struct LaneHandle {
    state: Arc<LaneState>,
    stop: CancellationToken,
    cancel: CancellationToken,
    done: std::sync::mpsc::Receiver<()>,
}

/// The consumer's context: rebalances and statistics.
struct GroupContext(Arc<Shared>);

impl ClientContext for GroupContext {
    fn stats(&self, statistics: Statistics) {
        let mut lag = self.0.lag.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        for (topic, t) in &statistics.topics {
            for (partition, p) in &t.partitions {
                if *partition < 0 || !self.0.has_lane(topic, *partition) {
                    continue;
                }
                let value = p.consumer_lag.max(0);
                lag.insert((topic.clone(), *partition), (value, p.fetchq_size));
                metrics::lag(&self.0.config.group, topic, *partition, value);
            }
        }
    }
}

impl ConsumerContext for GroupContext {
    fn pre_rebalance(&self, _consumer: &BaseConsumer<Self>, rebalance: &Rebalance<'_>) {
        metrics::rebalance(&self.0.config.group);
        match rebalance {
            Rebalance::Assign(tpl) => self.0.assign(tpl),
            Rebalance::Revoke(tpl) => self.0.revoke(tpl),
            Rebalance::Error(e) => tracing::warn!(group = %self.0.config.group, error = %e, "kafka rebalance failed"),
        }
    }

    fn commit_callback(&self, result: KafkaResult<()>, offsets: &TopicPartitionList) {
        if let Err(e) = &result {
            tracing::warn!(group = %self.0.config.group, error = %e, "kafka commit failed");
            self.0.commit_failed(offsets);
        }
        metrics::commit(&self.0.config.group, result.is_ok());
    }
}

/// Pauses and resumes one partition's fetching.
struct PartitionFlow {
    consumer: Weak<Kafka>,
    topic: String,
    partition: i32,
}

impl PartitionFlow {
    fn list(&self) -> TopicPartitionList {
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition(&self.topic, self.partition);
        tpl
    }
}

impl Flow for PartitionFlow {
    fn pause(&self) {
        if let Some(c) = self.consumer.upgrade()
            && let Err(e) = c.pause(&self.list())
        {
            tracing::warn!(topic = %self.topic, partition = self.partition, error = %e, "kafka pause failed");
        }
    }

    fn resume(&self) {
        if let Some(c) = self.consumer.upgrade()
            && let Err(e) = c.resume(&self.list())
        {
            tracing::warn!(topic = %self.topic, partition = self.partition, error = %e, "kafka resume failed");
        }
    }
}

/// How many records a partition's lane may hold: a batch can fill only if
/// the lane may hold that many records.
fn lane_max_in_flight(config: &KafkaSourceConfig) -> usize {
    config.batch.map_or(config.max_in_flight, |b| config.max_in_flight.max(b.max_records))
}

/// The consumer's librdkafka settings: Forkline's own, then `client`.
fn client_config(config: &KafkaSourceConfig) -> ClientConfig {
    let mut client = ClientConfig::new();
    client
        .set("bootstrap.servers", &config.brokers)
        .set("group.id", &config.group)
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("partition.assignment.strategy", "cooperative-sticky")
        .set("statistics.interval.ms", "5000");
    for (k, v) in &config.client {
        client.set(k, v);
    }
    client
}

/// librdkafka settings only producers use, copied to the dead-letter
/// producer from `client`: connection and security.
fn shared_setting(key: &str) -> bool {
    ["security.", "sasl.", "ssl.", "client.id", "socket."].iter().any(|p| key.starts_with(p))
}

impl Group {
    fn new(
        config: KafkaSourceConfig,
        parts: Parts,
        engine: Arc<Engine>,
        runtime: tokio::runtime::Handle,
    ) -> Result<Self, String> {
        let Parts { member, levels, dead_letter } = parts;
        let routes = config.routes.iter().map(|(t, p)| (t.clone(), Arc::from(p.as_str()))).collect();
        let shared = Arc::new(Shared {
            routes,
            engine,
            runtime,
            lanes: Mutex::default(),
            consumer: OnceLock::new(),
            dead_letter,
            drain_ms: AtomicU64::new(30_000),
            lag: Mutex::default(),
            member,
            levels,
            config,
        });
        let consumer: Kafka = client_config(&shared.config)
            .create_with_context(GroupContext(shared.clone()))
            .map_err(|e| format!("group `{}`: cannot create the consumer: {e}", shared.config.group))?;
        let consumer = Arc::new(consumer);
        let _ = shared.consumer.set(Arc::downgrade(&consumer));
        Ok(Self { shared, consumer })
    }

    async fn run(self, stop: CancellationToken, drain: Duration) -> Result<(), String> {
        let group = self.shared.config.group.clone();
        self.shared.drain_ms.store(u64::try_from(drain.as_millis()).unwrap_or(u64::MAX), AtomicOrdering::Relaxed);
        let topics: Vec<&str> = self.shared.config.routes.keys().map(String::as_str).collect();
        self.consumer.subscribe(&topics).map_err(|e| format!("group `{group}`: cannot subscribe: {e}"))?;
        let member = self.shared.member;
        tracing::info!(%group, member, topics = ?topics, "kafka source started");

        // The group's events and rebalances, on a thread of their own.
        let events_stop = CancellationToken::new();
        let events = {
            let (consumer, shared, stop) = (self.consumer.clone(), self.shared.clone(), events_stop.clone());
            std::thread::Builder::new()
                .name(if self.shared.levels.len() > 1 {
                    format!("kafka-{group}-{member}")
                } else {
                    format!("kafka-{group}")
                })
                .spawn(move || serve_events(&consumer, &shared, &stop))
                .map_err(|e| format!("group `{group}`: cannot start its thread: {e}"))?
        };

        // Commit what finished, until asked to stop.
        let every = Duration::from_millis(self.shared.config.commit_interval_ms);
        loop {
            tokio::select! {
                () = stop.cancelled() => break,
                () = tokio::time::sleep(every) => self.shared.commit(&self.consumer, CommitMode::Async),
            }
        }

        // Stop: drain every lane and commit, then leave the group.
        tracing::info!(%group, "kafka source draining");
        let shared = self.shared.clone();
        let consumer = self.consumer.clone();
        let drained = tokio::task::spawn_blocking(move || {
            let handles: Vec<_> = std::mem::take(&mut *shared.lanes()).into_iter().collect();
            if let Ok(assigned) = consumer.assignment() {
                let _ = consumer.pause(&assigned);
            }
            shared.drain(&consumer, handles);
            consumer.unsubscribe();
            // The revoke that follows runs on the events thread; give it a moment.
            let until = std::time::Instant::now() + Duration::from_secs(2);
            while std::time::Instant::now() < until && consumer.assignment().is_ok_and(|a| a.count() > 0) {
                std::thread::sleep(Duration::from_millis(20));
            }
        })
        .await;
        events_stop.cancel();
        let _ = tokio::task::spawn_blocking(move || events.join()).await;
        tracing::info!(%group, "kafka source stopped");
        drained.map_err(|e| format!("group `{group}`: draining failed: {e}"))
    }

    fn problems(&self) -> Vec<String> {
        let group = &self.shared.config.group;
        self.shared
            .lanes()
            .iter()
            .filter_map(|((topic, partition), lane)| {
                let why = lane.state.stopped()?;
                let at = lane.state.tracker().committable().unwrap_or_default();
                Some(format!("kafka group `{group}`: partition {topic}/{partition} stopped at offset {at}: {why}"))
            })
            .collect()
    }

    fn describe(&self) -> serde_json::Value {
        let lag = self.shared.lag.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone();
        let partitions: Vec<serde_json::Value> = self
            .shared
            .lanes()
            .iter()
            .map(|((topic, partition), lane)| {
                let tracker = lane.state.tracker();
                let state = if lane.state.stopped().is_some() {
                    "stopped"
                } else if lane.state.paused.load(AtomicOrdering::Relaxed) {
                    "paused"
                } else {
                    "running"
                };
                serde_json::json!({
                    "topic": topic,
                    "partition": partition,
                    "state": state,
                    "committed": tracker.committed(),
                    "in_flight": tracker.in_flight(),
                    "lag": lag.get(&(topic.clone(), *partition)).map(|l| l.0),
                    "prefetched_bytes": lag.get(&(topic.clone(), *partition)).map(|l| l.1),
                    "stopped_because": lane.state.stopped(),
                })
            })
            .collect();
        serde_json::json!({
            "kind": "kafka",
            "group": self.shared.config.group,
            "member": self.shared.member,
            "brokers": self.shared.config.brokers,
            "routes": self.shared.config.routes,
            "partitions": partitions,
        })
    }
}

/// Poll the group's own queue until `stop`: it serves rebalances (in
/// [`GroupContext::pre_rebalance`]), statistics and errors. Records come
/// through the partitions' own queues, never here.
fn serve_events(consumer: &Arc<Kafka>, shared: &Arc<Shared>, stop: &CancellationToken) {
    let runtime = match tokio::runtime::Builder::new_current_thread().enable_all().build() {
        Ok(rt) => rt,
        Err(e) => {
            tracing::error!(error = %e, "kafka: cannot start the events runtime");
            return;
        }
    };
    runtime.block_on(async {
        loop {
            tokio::select! {
                () = stop.cancelled() => return,
                event = consumer.recv() => match event {
                    Ok(message) => shared.stray(&message),
                    Err(e) => tracing::warn!(group = %shared.config.group, error = %e, "kafka consumer error"),
                },
            }
        }
    });
}

impl Shared {
    fn lanes(&self) -> std::sync::MutexGuard<'_, BTreeMap<(String, i32), LaneHandle>> {
        self.lanes.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn has_lane(&self, topic: &str, partition: i32) -> bool {
        self.lanes().contains_key(&(topic.to_owned(), partition))
    }

    fn drain_timeout(&self) -> Duration {
        Duration::from_millis(self.drain_ms.load(AtomicOrdering::Relaxed))
    }

    /// Partitions assigned to this member: split each one's queue off and
    /// start its lane, before librdkafka starts fetching it.
    fn assign(self: &Arc<Self>, tpl: &TopicPartitionList) {
        let Some(consumer) = self.consumer.get().and_then(Weak::upgrade) else {
            tracing::error!(group = %self.config.group, "kafka: assigned partitions before the consumer was ready");
            return;
        };
        for element in tpl.elements() {
            let (topic, partition) = (element.topic().to_owned(), element.partition());
            match consumer.split_partition_queue(&topic, partition) {
                Some(queue) => self.start_lane(&consumer, topic, partition, queue),
                None => tracing::error!(%topic, partition, "kafka: cannot split off the partition's queue"),
            }
        }
        tracing::info!(group = %self.config.group, partitions = tpl.count(), "kafka partitions assigned");
    }

    fn start_lane(
        self: &Arc<Self>,
        consumer: &Arc<Kafka>,
        topic: String,
        partition: i32,
        queue: StreamPartitionQueue<GroupContext>,
    ) {
        let state = Arc::new(LaneState::default());
        let (stop, cancel) = (CancellationToken::new(), CancellationToken::new());
        let (done_tx, done) = std::sync::mpsc::channel();
        let flow: Arc<dyn Flow> =
            Arc::new(PartitionFlow { consumer: Arc::downgrade(consumer), topic: topic.clone(), partition });
        // A batch can fill only if the lane may hold that many records.
        let max_in_flight = lane_max_in_flight(&self.config);
        let config = LaneConfig { ordering: self.config.ordering, max_in_flight, batch: self.config.batch };
        let shared = self.clone();
        let topic_name: Arc<str> = Arc::from(topic.as_str());
        let runner = move |work: Vec<Received>| -> BoxFuture<'static, Outcome> {
            Box::pin(handle(shared.clone(), topic_name.clone(), partition, work))
        };
        let records = Box::pin(futures_util::stream::unfold(queue, |queue| async move {
            loop {
                let next = match queue.recv().await {
                    Ok(message) => Some(owned(&message)),
                    Err(e) => {
                        tracing::warn!(error = %e, "kafka partition queue error");
                        None
                    }
                };
                if let Some(record) = next {
                    return Some((record, queue));
                }
            }
        }));
        let lane_state = state.clone();
        let (lane_stop, lane_cancel) = (stop.clone(), cancel.clone());
        let span = tracing::info_span!("kafka_partition", topic = %topic, partition);
        self.runtime.spawn(
            async move {
                lane::run(records, config, runner, lane_state, flow, lane_stop, lane_cancel).await;
                let _ = done_tx.send(());
            }
            .instrument(span),
        );
        self.lanes().insert((topic, partition), LaneHandle { state, stop, cancel, done });
    }

    /// Partitions taken from this member: stop their lanes, wait for their
    /// runs, commit, then let librdkafka hand them over.
    fn revoke(&self, tpl: &TopicPartitionList) {
        let Some(consumer) = self.consumer.get().and_then(Weak::upgrade) else { return };
        let handles: Vec<((String, i32), LaneHandle)> = {
            let mut lanes = self.lanes();
            tpl.elements()
                .iter()
                .filter_map(|e| {
                    let key = (e.topic().to_owned(), e.partition());
                    lanes.remove(&key).map(|h| (key, h))
                })
                .collect()
        };
        tracing::info!(group = %self.config.group, partitions = handles.len(), "kafka partitions revoked");
        self.drain(&consumer, handles);
    }

    /// Stop `handles`' lanes and wait for their runs up to the drain timeout
    /// (cancelling what is left), then commit their offsets.
    fn drain(&self, consumer: &Kafka, handles: Vec<((String, i32), LaneHandle)>) {
        for (_, h) in &handles {
            h.stop.cancel();
        }
        let until = std::time::Instant::now() + self.drain_timeout();
        for ((topic, partition), h) in &handles {
            let left = until.saturating_duration_since(std::time::Instant::now());
            if h.done.recv_timeout(left).is_err() {
                tracing::warn!(%topic, partition, "kafka: runs still going after the drain timeout; cancelling them");
                h.cancel.cancel();
                let _ = h.done.recv_timeout(Duration::from_secs(1));
            }
        }
        let mut tpl = TopicPartitionList::new();
        for ((topic, partition), h) in &handles {
            if let Some(offset) = h.state.tracker().take_commit() {
                let _ = tpl.add_partition_offset(topic, *partition, Offset::Offset(offset));
            }
            metrics::forget_partition(&self.config.group, topic, *partition);
            self.lag.lock().unwrap_or_else(std::sync::PoisonError::into_inner).remove(&(topic.clone(), *partition));
        }
        if tpl.count() > 0 {
            let result = consumer.commit(&tpl, CommitMode::Sync);
            if let Err(e) = &result {
                tracing::warn!(group = %self.config.group, error = %e, "kafka commit failed");
            }
            metrics::commit(&self.config.group, result.is_ok());
        }
    }

    /// Commit every partition's committable offset that moved.
    fn commit(&self, consumer: &Kafka, mode: CommitMode) {
        let mut tpl = TopicPartitionList::new();
        let (mut in_flight, mut paused) = (0, 0);
        for ((topic, partition), lane) in self.lanes().iter() {
            let mut tracker = lane.state.tracker();
            in_flight += tracker.in_flight();
            paused += usize::from(lane.state.paused.load(AtomicOrdering::Relaxed));
            if let Some(offset) = tracker.take_commit() {
                let _ = tpl.add_partition_offset(topic, *partition, Offset::Offset(offset));
            }
        }
        let mine = &self.levels[self.member];
        mine.in_flight.store(in_flight, AtomicOrdering::Relaxed);
        mine.paused.store(paused, AtomicOrdering::Relaxed);
        let sum = |f: fn(&Levels) -> &AtomicUsize| self.levels.iter().map(|l| f(l).load(AtomicOrdering::Relaxed)).sum();
        metrics::levels(&self.config.group, sum(|l| &l.in_flight), sum(|l| &l.paused));
        if tpl.count() == 0 {
            return;
        }
        if let Err(e) = consumer.commit(&tpl, mode) {
            tracing::warn!(group = %self.config.group, error = %e, "kafka commit failed");
            metrics::commit(&self.config.group, false);
            self.commit_failed(&tpl);
        }
    }

    /// A commit of `tpl` failed: its partitions still here commit again at
    /// the next interval, even if nothing more finishes.
    fn commit_failed(&self, tpl: &TopicPartitionList) {
        let lanes = self.lanes();
        for e in tpl.elements() {
            if let (Offset::Offset(offset), Some(lane)) =
                (e.offset(), lanes.get(&(e.topic().to_owned(), e.partition())))
            {
                lane.state.tracker().commit_failed(offset);
            }
        }
    }

    /// A record on the group's own queue: its partition's queue was not split
    /// off in time. Running it here could break its partition's order, so
    /// the partition stops instead; its offset is never committed.
    fn stray(&self, message: &BorrowedMessage<'_>) {
        let (topic, partition, offset) = (message.topic().to_owned(), message.partition(), message.offset());
        tracing::error!(%topic, partition, offset, "kafka: a record arrived outside its partition's queue");
        if let Some(lane) = self.lanes().get(&(topic, partition)) {
            lane.state.tracker().start(offset);
            *lane.state.stopped.lock().unwrap_or_else(std::sync::PoisonError::into_inner) =
                Some(format!("offset {offset} arrived outside the partition's queue"));
            lane.stop.cancel();
        }
    }
}

/// A borrowed message, owned.
fn owned(message: &BorrowedMessage<'_>) -> Received {
    let headers = message
        .headers()
        .map(|h| h.iter().map(|h| (h.key.to_owned(), h.value.map(Bytes::copy_from_slice))).collect())
        .unwrap_or_default();
    Received {
        offset: message.offset(),
        key: message.key().map(Bytes::copy_from_slice),
        value: message.payload().map(Bytes::copy_from_slice),
        headers,
        timestamp: message.timestamp().to_millis(),
    }
}

/// The request environment for one record of `topic`.
pub(crate) fn record_env(topic: &str, partition: i32, record: &Received) -> RequestEnv {
    let mut env = RequestEnv::new(Protocol::Kafka, tokio::time::Instant::now());
    env.route = topic.to_owned();
    for (k, v) in &record.headers {
        if let (Ok(name), Some(Ok(value))) =
            (http::HeaderName::try_from(k.as_str()), v.as_deref().map(http::HeaderValue::from_bytes))
        {
            env.metadata.append(name, value);
        }
    }
    let mut meta = KafkaMeta::new(topic, partition, record.offset);
    meta.key = record.key.clone();
    meta.headers = record.headers.clone();
    meta.timestamp = record.timestamp;
    meta.tombstone = record.value.is_none();
    env.kafka = Some(Arc::new(meta));
    env
}

/// Run a unit of work: a record, or in batch mode a batch.
async fn handle(shared: Arc<Shared>, topic: Arc<str>, partition: i32, work: Vec<Received>) -> Outcome {
    if shared.config.batch.is_some() {
        return crate::batch::handle(&shared, &topic, partition, work).await;
    }
    let mut outcome = Outcome::Done;
    for record in work {
        outcome = handle_record(&shared, &topic, partition, record).await;
        if outcome != Outcome::Done {
            break;
        }
    }
    outcome
}

/// Run a record's plan, retrying failures; after the last attempt, send it
/// to the dead-letter topic, or stop the partition.
async fn handle_record(shared: &Arc<Shared>, topic: &Arc<str>, partition: i32, record: Received) -> Outcome {
    let group = &shared.config.group;
    let Some(plan) = shared.routes.get(&**topic) else {
        return Outcome::Stop(format!("no plan for topic `{topic}`"));
    };
    let retry = shared.config.retry;
    let mut failure = (ErrorKind::Internal, String::new());
    for attempt in 1..=retry.attempts {
        if attempt > 1 {
            metrics::retry(group, topic);
            tokio::time::sleep(retry.backoff(attempt - 1)).await;
        }
        let env = record_env(topic, partition, &record);
        let span = forkline_server::telemetry::inbound_span("kafka", &env.metadata);
        let body = record.value.clone().unwrap_or_default();
        match shared.engine.call(plan, Request { body, env }).instrument(span).await {
            Ok(reply) if reply.status == Status::Ok => {
                metrics::record(group, topic, "ok", 1);
                return Outcome::Done;
            }
            Ok(reply) => {
                let kind = match reply.status {
                    Status::Error(kind) => kind,
                    Status::Ok => ErrorKind::Internal,
                };
                failure = (kind, reply_message(&reply.body));
                // A record the plan can't read fails the same way every time.
                if kind == ErrorKind::BadRequest {
                    break;
                }
            }
            Err(e) => failure = (ErrorKind::Internal, e.to_string()),
        }
    }
    failed(shared, topic, partition, &[record], plan, failure).await
}

/// The text of a failure reply, for a log line and the dead-letter headers.
pub(crate) fn reply_message(body: &Bytes) -> String {
    String::from_utf8_lossy(body).chars().take(1000).collect()
}

/// Records whose last attempt failed: to the dead-letter topic, each with
/// why in its headers, or the partition stops.
pub(crate) async fn failed(
    shared: &Arc<Shared>,
    topic: &str,
    partition: i32,
    records: &[Received],
    plan: &str,
    (kind, message): (ErrorKind, String),
) -> Outcome {
    let group = &shared.config.group;
    let first = records.first().map_or(-1, |r| r.offset);
    let (Some(dlq), Some(producer)) = (&shared.config.dead_letter, &shared.dead_letter) else {
        tracing::error!(%group, %topic, partition, offset = first, %kind, %message, "kafka record failed; the partition stops");
        metrics::record(group, topic, "stopped", records.len());
        return Outcome::Stop(format!("{kind}: {message}"));
    };
    for record in records {
        let mut headers = record.headers.clone();
        for (k, v) in [
            ("forkline-error-kind", kind.as_str().to_owned()),
            ("forkline-error-message", message.clone()),
            ("forkline-plan", plan.to_owned()),
            ("forkline-topic", topic.to_owned()),
            ("forkline-partition", partition.to_string()),
            ("forkline-offset", record.offset.to_string()),
        ] {
            headers.push((k.to_owned(), Some(Bytes::from(v))));
        }
        // The record's offset is committed only once it is safe in the
        // dead-letter topic; if that fails too, the partition stops.
        let mut sent = Err(String::new());
        for attempt in 0..5u32 {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(200 << attempt)).await;
            }
            sent = producer
                .send(dlq, record.key.as_deref(), record.value.as_deref(), &headers, true)
                .await
                .map(|_| ())
                .map_err(|e| e.message().to_owned());
            if sent.is_ok() {
                break;
            }
        }
        if let Err(e) = sent {
            metrics::record(group, topic, "stopped", 1);
            return Outcome::Stop(format!(
                "offset {}: cannot send it to the dead-letter topic `{dlq}`: {e}",
                record.offset
            ));
        }
        tracing::warn!(%group, %topic, partition, offset = record.offset, %kind, "kafka record sent to the dead-letter topic");
    }
    metrics::record(group, topic, "dead_letter", records.len());
    metrics::dead_letter(group, topic, records.len());
    Outcome::Done
}
