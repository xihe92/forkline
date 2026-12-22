//! The Kafka source against a real broker. Set `FORKLINE_KAFKA_BROKERS`
//! (`127.0.0.1:9092` for `benchmarks/kafka-vs-spring/scripts/kafka.sh
//! start`) to run them; without it they pass without doing anything. CI runs
//! them against a single KRaft broker. Each test makes its own topics.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use forkline_core::{
    Build, BuildError, Ctx, Decode, ErrorKind, Module, NoConfig, NodeError, PlanError, Registry, Reply,
    ServiceRegistry, Terminal,
};
use forkline_engine::Engine;
use forkline_kafka::Ack;
use forkline_server::source::{RunningSource, Source};
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::message::{Headers, Message};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::{ClientConfig, Offset, TopicPartitionList};
use serde::Deserialize;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

fn brokers() -> Option<String> {
    std::env::var("FORKLINE_KAFKA_BROKERS").ok().filter(|b| !b.is_empty())
}

macro_rules! need_broker {
    () => {
        match brokers() {
            Some(b) => b,
            None => {
                eprintln!("skipped: set FORKLINE_KAFKA_BROKERS to run the broker tests");
                return;
            }
        }
    };
}

/// One processed record, as a plan saw it.
#[derive(Clone, Debug)]
struct Seen {
    instance: String,
    partition: i32,
    offset: i64,
    key: Option<Bytes>,
    start: Instant,
    end: Instant,
}

#[derive(Default)]
struct Log(Mutex<Vec<Seen>>);

impl Log {
    fn all(&self) -> Vec<Seen> {
        self.0.lock().unwrap().clone()
    }
    fn offsets(&self) -> BTreeSet<(i32, i64)> {
        self.all().iter().map(|s| (s.partition, s.offset)).collect()
    }
}

forkline_macros::interface! {
    #[forkline(crate = forkline_core)]
    pub struct ValueIo { engraved value: Bytes }
}

struct Dec;
impl Build for Dec {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Decode for Dec {
    type Io<'a> = ValueIo<'a>;
    fn decode(&self, _: &Ctx, body: &Bytes, mut io: ValueIo<'_>) -> Result<(), NodeError> {
        if body.as_ref() == b"bad" {
            return Err(NodeError::bad_request("unreadable"));
        }
        io.set_value(body.clone());
        Ok(())
    }
}

forkline_macros::interface! {
    #[forkline(crate = forkline_core)]
    pub struct ReadValue { read value: Bytes }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RecordConfig {
    instance: String,
}

/// Logs the record; `fail` fails, `slow:<ms>` waits first.
struct Record(String);
impl Build for Record {
    type Config = RecordConfig;
    fn build(c: RecordConfig) -> Result<Self, BuildError> {
        Ok(Self(c.instance))
    }
}
impl Module for Record {
    type Io<'a> = ReadValue<'a>;
    async fn call(&self, cx: &Ctx, io: ReadValue<'_>) -> Result<(), NodeError> {
        let log = cx.service::<Arc<Log>>("log")?;
        let meta = cx.env().kafka.clone().expect("a kafka record");
        let start = Instant::now();
        let value = String::from_utf8_lossy(io.value()).into_owned();
        if let Some(ms) = value.split("slow:").nth(1) {
            tokio::time::sleep(Duration::from_millis(ms.parse().unwrap())).await;
        }
        if value == "fail" {
            return Err(NodeError::new(ErrorKind::Module, "refused"));
        }
        log.0.lock().unwrap().push(Seen {
            instance: self.0.clone(),
            partition: meta.partition,
            offset: meta.offset,
            key: meta.key.clone(),
            start,
            end: Instant::now(),
        });
        Ok(())
    }
}

struct Answer;
impl Build for Answer {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Terminal for Answer {
    type Io<'a> = forkline_core::Empty<'a>;
    fn respond(&self, _: &Ctx, _: Self::Io<'_>, e: &PlanError) -> Result<Reply, NodeError> {
        Ok(Reply::error(e.kind, e.message.clone()))
    }
}

fn engine(instance: &str, log: &Arc<Log>) -> Arc<Engine> {
    let registry = Registry::builder()
        .decode::<Dec>("Dec")
        .module::<Record>("Record")
        .encode::<Ack>("Ack")
        .terminal::<Answer>("Answer")
        .build()
        .unwrap();
    let plans = format!(
        "[plans.consume]\nroot = \"decode\"\nterminal = \"error\"\ntime_budget_ms = 10000\n\
         links = [\"decode -> record\", \"record -> ack\"]\n[plans.consume.nodes]\n\
         decode = {{ module = \"Dec\" }}\nrecord = {{ module = \"Record\", config = {{ instance = \"{instance}\" }} }}\n\
         ack = {{ module = \"Ack\" }}\nerror = {{ module = \"Answer\" }}\n"
    );
    let services = ServiceRegistry::new().with("log", log.clone());
    Arc::new(
        Engine::with_services(
            Arc::new(registry),
            &forkline_plan::PlansFile::from_toml_str(&plans).unwrap(),
            Arc::new(services),
        )
        .unwrap(),
    )
}

fn unique(name: &str) -> String {
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    format!("fl-{name}-{nanos}")
}

async fn create_topic(brokers: &str, topic: &str, partitions: i32) {
    let admin: AdminClient<DefaultClientContext> =
        ClientConfig::new().set("bootstrap.servers", brokers).create().unwrap();
    let results = admin
        .create_topics(&[NewTopic::new(topic, partitions, TopicReplication::Fixed(1))], &AdminOptions::new())
        .await
        .unwrap();
    for r in results {
        r.unwrap();
    }
}

/// Send `(partition, key, value)` records, in order.
async fn produce(brokers: &str, topic: &str, records: &[(i32, String, String)]) {
    let producer: FutureProducer = ClientConfig::new().set("bootstrap.servers", brokers).create().unwrap();
    for (partition, key, value) in records {
        let record = FutureRecord::to(topic).partition(*partition).key(key.as_bytes()).payload(value.as_bytes());
        producer.send(record, Duration::from_secs(10)).await.unwrap();
    }
}

/// The group's committed offset per partition (`-1001` when none).
fn committed(brokers: &str, group: &str, topic: &str, partitions: i32) -> Vec<i64> {
    let consumer: BaseConsumer =
        ClientConfig::new().set("bootstrap.servers", brokers).set("group.id", group).create().unwrap();
    let mut tpl = TopicPartitionList::new();
    for p in 0..partitions {
        tpl.add_partition(topic, p);
    }
    // A new broker answers `NotCoordinator` while it sets up its offsets
    // topic; ask again.
    let until = std::time::Instant::now() + Duration::from_secs(60);
    let got = loop {
        match consumer.committed_offsets(tpl.clone(), Duration::from_secs(10)) {
            Ok(got) => break got,
            Err(e) if std::time::Instant::now() < until => {
                eprintln!("asking for the committed offsets again: {e}");
                std::thread::sleep(Duration::from_millis(500));
            }
            Err(e) => panic!("committed offsets: {e}"),
        }
    };
    (0..partitions)
        .map(|p| match got.find_partition(topic, p).map(|e| e.offset()) {
            Some(Offset::Offset(o)) => o,
            _ => -1001,
        })
        .collect()
}

/// A source section for `group` reading `topic` into plan `consume`.
fn section(brokers: &str, group: &str, topic: &str, extra: &str) -> toml::Value {
    section_for(brokers, group, topic, "consume", extra)
}

/// A source section for `group` reading `topic` into `plan`.
fn section_for(brokers: &str, group: &str, topic: &str, plan: &str, extra: &str) -> toml::Value {
    let text = format!(
        "[[kafka]]\nbrokers = \"{brokers}\"\ngroup = \"{group}\"\nroutes = {{ \"{topic}\" = \"{plan}\" }}\n\
         commit_interval_ms = 100\nclient = {{ \"auto.offset.reset\" = \"earliest\", \"session.timeout.ms\" = \"6000\" }}\n{extra}"
    );
    let mut table: toml::Table = toml::from_str(&text).unwrap();
    table.remove("kafka").unwrap()
}

/// A started source and how to stop it.
struct Started {
    running: Arc<dyn RunningSource>,
    stop: CancellationToken,
    task: tokio::task::JoinHandle<Result<(), String>>,
}

fn start(section: &toml::Value, engine: Arc<Engine>, drain: Duration) -> Started {
    let source = forkline_kafka::source();
    source.check(section, &engine).unwrap();
    let running = source.start(section, engine).unwrap();
    let stop = CancellationToken::new();
    let task = tokio::spawn(running.clone().run(stop.clone(), drain));
    Started { running, stop, task }
}

impl Started {
    async fn stop(self) {
        self.stop.cancel();
        self.task.await.unwrap().unwrap();
    }
}

/// Wait until `done` holds, or fail after `secs`.
async fn wait_for(secs: u64, what: &str, mut done: impl FnMut() -> bool) {
    let until = std::time::Instant::now() + Duration::from_secs(secs);
    while !done() {
        assert!(std::time::Instant::now() < until, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn records(partitions: i32, per_partition: usize, value: impl Fn(i32, usize) -> String) -> Vec<(i32, String, String)> {
    (0..per_partition)
        .flat_map(|i| (0..partitions).map(move |p| (p, i, p)))
        .map(|(p, i, _)| (p, format!("k{}", i % 5), value(p, i)))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_record_is_processed_and_its_offset_committed() {
    let brokers = need_broker!();
    let (topic, group) = (unique("all"), unique("g"));
    create_topic(&brokers, &topic, 4).await;
    produce(&brokers, &topic, &records(4, 50, |_, i| format!("v{i}"))).await;
    let log = Arc::new(Log::default());
    let source = start(&section(&brokers, &group, &topic, ""), engine("a", &log), Duration::from_secs(10));
    wait_for(60, "200 records", || log.offsets().len() == 200).await;
    source.stop().await;
    assert_eq!(committed(&brokers, &group, &topic, 4), [50, 50, 50, 50]);
    // In order, one at a time per partition.
    for p in 0..4 {
        let mine: Vec<Seen> = log.all().into_iter().filter(|s| s.partition == p).collect();
        assert!(mine.windows(2).all(|w| w[0].offset < w[1].offset && w[0].end <= w[1].start), "partition {p}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn records_cut_off_by_a_stop_are_processed_by_the_next_member() {
    let brokers = need_broker!();
    let (topic, group) = (unique("cut"), unique("g"));
    create_topic(&brokers, &topic, 2).await;
    produce(&brokers, &topic, &records(2, 20, |_, _| "slow:50".into())).await;
    let log = Arc::new(Log::default());
    // No time to drain: the runs going are cancelled, and not committed.
    let first = start(&section(&brokers, &group, &topic, ""), engine("a", &log), Duration::ZERO);
    wait_for(60, "some records", || log.offsets().len() >= 10).await;
    first.stop().await;
    let after_first = log.offsets().len();
    let second = start(&section(&brokers, &group, &topic, ""), engine("b", &log), Duration::from_secs(10));
    wait_for(60, "every record", || log.offsets().len() == 40).await;
    second.stop().await;
    assert!(after_first < 40, "the first member was cut off");
    let all = log.all();
    assert_eq!(log.offsets().len(), 40, "none missing");
    println!("{} runs for 40 records: {} delivered again", all.len(), all.len() - 40);
    assert_eq!(committed(&brokers, &group, &topic, 2), [20, 20]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn members_joining_and_leaving_lose_nothing_and_keep_each_partitions_order() {
    let brokers = need_broker!();
    let (topic, group) = (unique("rebalance"), unique("g"));
    create_topic(&brokers, &topic, 6).await;
    let log = Arc::new(Log::default());
    let a = start(&section(&brokers, &group, &topic, ""), engine("a", &log), Duration::from_secs(10));
    // Produce a round to every partition every 100 ms until told to stop.
    let enough = CancellationToken::new();
    let producing = {
        let (brokers, topic, enough) = (brokers.clone(), topic.clone(), enough.clone());
        tokio::spawn(async move {
            let mut rounds = 0;
            while !enough.is_cancelled() {
                produce(&brokers, &topic, &records(6, 1, |_, _| "slow:5".to_string())).await;
                rounds += 1;
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            rounds
        })
    };
    tokio::time::sleep(Duration::from_secs(1)).await;
    let b = start(&section(&brokers, &group, &topic, ""), engine("b", &log), Duration::from_secs(10));
    let b_ran = |log: &Log| log.all().iter().filter(|s| s.instance == "b").count();
    wait_for(60, "b to get partitions and run records", || b_ran(&log) >= 6).await;
    b.stop().await;
    let after_b = log.all().len();
    wait_for(60, "a to take the partitions back", || log.all().len() >= after_b + 12).await;
    enough.cancel();
    let rounds = producing.await.unwrap();
    let total = rounds * 6;
    wait_for(60, "every record", || log.offsets().len() == total).await;
    a.stop().await;
    // Within one member, a partition's records ran in offset order.
    let all = log.all();
    for instance in ["a", "b"] {
        for p in 0..6 {
            let mine: Vec<i64> =
                all.iter().filter(|s| s.instance == instance && s.partition == p).map(|s| s.offset).collect();
            assert!(mine.windows(2).all(|w| w[0] < w[1]), "{instance}, partition {p}: {mine:?}");
        }
    }
    let per_partition = i64::try_from(rounds).unwrap();
    assert_eq!(committed(&brokers, &group, &topic, 6), [per_partition; 6]);
}

/// The partitions each member of a started source owns, by member.
fn owned(running: &Arc<dyn RunningSource>) -> Vec<Vec<i64>> {
    let described = running.describe();
    described
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["partitions"].as_array().unwrap().iter().map(|p| p["partition"].as_i64().unwrap()).collect())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn consumers_split_the_partitions_and_each_record_runs_once() {
    let brokers = need_broker!();
    let (topic, group) = (unique("consumers"), unique("g"));
    create_topic(&brokers, &topic, 6).await;
    let log = Arc::new(Log::default());
    let extra = "consumers = 3\n";
    let source = start(&section(&brokers, &group, &topic, extra), engine("a", &log), Duration::from_secs(10));
    // Three members of the group, settling on two partitions each.
    wait_for(60, "two partitions per member", || {
        let owned = owned(&source.running);
        owned.len() == 3 && owned.iter().all(|p| p.len() == 2)
    })
    .await;
    let mut all = owned(&source.running).concat();
    all.sort_unstable();
    assert_eq!(all, [0, 1, 2, 3, 4, 5], "each partition has one owner");
    let described = source.running.describe();
    let members: Vec<u64> = described.as_array().unwrap().iter().map(|m| m["member"].as_u64().unwrap()).collect();
    assert_eq!(members, [0, 1, 2]);

    produce(&brokers, &topic, &records(6, 20, |_, _| "slow:5".into())).await;
    wait_for(60, "120 records", || log.offsets().len() == 120).await;
    source.stop().await;
    assert_eq!(log.all().len(), 120, "no record ran twice");
    assert_eq!(committed(&brokers, &group, &topic, 6), [20; 6]);
    for p in 0..6 {
        let mine: Vec<Seen> = log.all().into_iter().filter(|s| s.partition == p).collect();
        assert!(mine.windows(2).all(|w| w[0].offset < w[1].offset && w[0].end <= w[1].start), "partition {p}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_gauges_count_every_member_of_a_section() {
    let brokers = need_broker!();
    let (topic, group) = (unique("gauges"), unique("g"));
    create_topic(&brokers, &topic, 4).await;
    produce(&brokers, &topic, &records(4, 10, |_, _| "slow:300".into())).await;
    let log = Arc::new(Log::default());
    let extra = "consumers = 2\nmax_in_flight = 2\n";
    let source = start(&section(&brokers, &group, &topic, extra), engine("a", &log), Duration::ZERO);
    let mut registry = prometheus_client::registry::Registry::default();
    forkline_kafka::source().register_metrics(&mut registry);
    // Every partition, across both members, pauses at two records.
    let want = format!("forkline_kafka_paused_partitions{{source=\"{group}\"}} 4");
    wait_for(60, "four paused partitions in the gauge", || {
        let mut text = String::new();
        prometheus_client::encoding::text::encode(&mut text, &registry).unwrap();
        text.contains(&want)
    })
    .await;
    assert_eq!(owned(&source.running).iter().map(Vec::len).collect::<Vec<_>>(), [2, 2]);
    source.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ordering_by_key_keeps_each_keys_order_and_runs_keys_in_parallel() {
    let brokers = need_broker!();
    let (topic, group) = (unique("keys"), unique("g"));
    create_topic(&brokers, &topic, 1).await;
    let recs: Vec<(i32, String, String)> =
        (0..40).map(|i| (0, format!("k{}", i % 4), format!("slow:{}", 5 + (i * 7) % 20))).collect();
    produce(&brokers, &topic, &recs).await;
    let log = Arc::new(Log::default());
    let extra = "ordering = \"key\"\nmax_in_flight = 16\n";
    let source = start(&section(&brokers, &group, &topic, extra), engine("a", &log), Duration::from_secs(10));
    wait_for(60, "40 records", || log.offsets().len() == 40).await;
    source.stop().await;
    let all = log.all();
    let mut by_key: BTreeMap<Bytes, Vec<Seen>> = BTreeMap::new();
    for s in &all {
        by_key.entry(s.key.clone().unwrap()).or_default().push(s.clone());
    }
    for (key, seen) in &by_key {
        assert!(seen.windows(2).all(|w| w[0].offset < w[1].offset && w[0].end <= w[1].start), "key {key:?}");
    }
    let parallel = all.iter().any(|a| all.iter().any(|b| a.key != b.key && a.start < b.end && b.start < a.end));
    assert!(parallel, "different keys ran at once");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failing_record_goes_to_the_dead_letter_topic_with_why() {
    let brokers = need_broker!();
    let (topic, dlq, group) = (unique("fails"), unique("dlq"), unique("g"));
    create_topic(&brokers, &topic, 1).await;
    create_topic(&brokers, &dlq, 1).await;
    let recs = vec![
        (0, "k".to_string(), "one".to_string()),
        (0, "k".into(), "fail".into()),
        (0, "k".into(), "bad".into()),
        (0, "k".into(), "two".into()),
    ];
    produce(&brokers, &topic, &recs).await;
    let log = Arc::new(Log::default());
    let extra = format!("dead_letter = \"{dlq}\"\nretry = {{ attempts = 3, backoff_ms = 10, max_backoff_ms = 20 }}\n");
    let source = start(&section(&brokers, &group, &topic, &extra), engine("a", &log), Duration::from_secs(10));
    wait_for(60, "the good records", || log.offsets().len() == 2).await;
    wait_for(30, "the commit past them", || committed(&brokers, &group, &topic, 1) == [4]).await;
    source.stop().await;

    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .set("group.id", unique("reader"))
        .set("auto.offset.reset", "earliest")
        .create()
        .unwrap();
    consumer.subscribe(&[&dlq]).unwrap();
    let mut dead = Vec::new();
    let until = std::time::Instant::now() + Duration::from_secs(30);
    while dead.len() < 2 && std::time::Instant::now() < until {
        if let Some(Ok(m)) = consumer.poll(Duration::from_millis(200)) {
            let headers: BTreeMap<String, String> = m
                .headers()
                .map(|h| {
                    h.iter()
                        .map(|h| (h.key.to_owned(), String::from_utf8_lossy(h.value.unwrap_or_default()).into_owned()))
                        .collect()
                })
                .unwrap_or_default();
            dead.push((String::from_utf8_lossy(m.payload().unwrap_or_default()).into_owned(), headers));
        }
    }
    assert_eq!(dead.len(), 2, "{dead:?}");
    assert_eq!(dead[0].0, "fail");
    assert_eq!(dead[0].1["forkline-error-kind"], "module");
    assert_eq!(dead[0].1["forkline-error-message"], "refused");
    assert_eq!(dead[0].1["forkline-offset"], "1");
    assert_eq!(dead[0].1["forkline-plan"], "consume");
    assert_eq!(dead[1].0, "bad");
    assert_eq!(dead[1].1["forkline-error-kind"], "bad_request", "not retried");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn without_a_dead_letter_topic_the_partition_stops_and_says_so() {
    let brokers = need_broker!();
    let (topic, group) = (unique("stops"), unique("g"));
    create_topic(&brokers, &topic, 1).await;
    let recs =
        vec![(0, "k".to_string(), "one".to_string()), (0, "k".into(), "fail".into()), (0, "k".into(), "two".into())];
    produce(&brokers, &topic, &recs).await;
    let log = Arc::new(Log::default());
    let extra = "retry = { attempts = 2, backoff_ms = 10, max_backoff_ms = 10 }\n";
    let source = start(&section(&brokers, &group, &topic, extra), engine("a", &log), Duration::from_secs(10));
    wait_for(60, "the stop", || !source.running.problems().is_empty()).await;
    let problems = source.running.problems();
    assert!(problems[0].contains(&format!("partition {topic}/0 stopped at offset 1: module: refused")), "{problems:?}");
    let described = source.running.describe();
    assert_eq!(described[0]["partitions"][0]["state"], "stopped", "{described}");
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(log.offsets().len(), 1, "nothing after the failed record ran");
    source.stop().await;
    assert_eq!(committed(&brokers, &group, &topic, 1), [1], "the failed record is never committed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_plan_pauses_its_partition_at_max_in_flight() {
    let brokers = need_broker!();
    let (topic, group) = (unique("slow"), unique("g"));
    create_topic(&brokers, &topic, 1).await;
    produce(&brokers, &topic, &records(1, 30, |_, _| "slow:100".into())).await;
    let log = Arc::new(Log::default());
    let extra = "max_in_flight = 4\n";
    let source = start(&section(&brokers, &group, &topic, extra), engine("a", &log), Duration::from_secs(10));
    wait_for(30, "the pause", || source.running.describe()[0]["partitions"][0]["state"] == "paused").await;
    let in_flight = source.running.describe()[0]["partitions"][0]["in_flight"].as_u64().unwrap();
    assert!(in_flight <= 4, "{in_flight} fetched and not finished");
    source.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pausing_keeps_what_is_fetched_ahead_to_about_one_fetch() {
    let brokers = need_broker!();
    let (topic, group) = (unique("prefetch"), unique("g"));
    create_topic(&brokers, &topic, 1).await;
    // A 20 MB backlog on one partition, in 10 kB records.
    let value = format!("{}slow:1000", "x".repeat(10_000));
    let producer: FutureProducer = ClientConfig::new().set("bootstrap.servers", &brokers).create().unwrap();
    let sends = (0..2000).map(|_| {
        producer.send(FutureRecord::<str, str>::to(&topic).partition(0).payload(&value), Duration::from_secs(30))
    });
    for sent in futures_util::future::join_all(sends).await {
        sent.unwrap();
    }
    let text = format!(
        "[[kafka]]\nbrokers = \"{brokers}\"\ngroup = \"{group}\"\nroutes = {{ \"{topic}\" = \"consume\" }}\n\
         max_in_flight = 2\nclient = {{ \"auto.offset.reset\" = \"earliest\", \"statistics.interval.ms\" = \"200\" }}\n"
    );
    let mut table: toml::Table = toml::from_str(&text).unwrap();
    let log = Arc::new(Log::default());
    let source = start(&table.remove("kafka").unwrap(), engine("a", &log), Duration::ZERO);
    let prefetched = || source.running.describe()[0]["partitions"][0]["prefetched_bytes"].as_u64();
    wait_for(30, "the pause and a statistics report", || {
        source.running.describe()[0]["partitions"][0]["state"] == "paused" && prefetched().is_some()
    })
    .await;
    // The lane takes records as they come until it holds `max_in_flight`,
    // then pauses the partition: librdkafka holds at most what it was
    // fetching then (a fetch is up to 1 MiB per partition), however large
    // its own limit (`queued.max.messages.kbytes`, 64 MiB per partition).
    let mut most = 0;
    for _ in 0..30 {
        most = most.max(prefetched().unwrap_or(0));
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    println!("at most {most} bytes fetched ahead");
    assert!(most <= 3 << 20, "{most} bytes fetched ahead of a paused partition");
    source.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_lets_the_runs_finish_and_commits_them() {
    let brokers = need_broker!();
    let (topic, group) = (unique("drain"), unique("g"));
    create_topic(&brokers, &topic, 1).await;
    produce(&brokers, &topic, &records(1, 20, |_, _| "slow:200".into())).await;
    let log = Arc::new(Log::default());
    let source = start(&section(&brokers, &group, &topic, ""), engine("a", &log), Duration::from_secs(10));
    wait_for(30, "a few records", || log.offsets().len() >= 3).await;
    // One record is running now; the drain lets it finish.
    let at_stop = log.offsets().len() as i64;
    source.stop().await;
    let done = log.offsets().len() as i64;
    assert!(done > at_stop && done < 20, "{at_stop} done at the stop, {done} after");
    assert_eq!(committed(&brokers, &group, &topic, 1), [done], "exactly what finished is committed");
}

forkline_macros::interface! {
    #[forkline(crate = forkline_core)]
    pub struct TagIo { read value: Bytes, engraved key: Bytes, engraved headers: Vec<(String, Option<Bytes>)> }
}

/// Keys the record by its value, and adds a header.
struct Tag;
impl Build for Tag {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Module for Tag {
    type Io<'a> = TagIo<'a>;
    async fn call(&self, _: &Ctx, mut io: TagIo<'_>) -> Result<(), NodeError> {
        let value = io.value().clone();
        io.set_key(value);
        io.set_headers(vec![("seen-by".into(), Some(Bytes::from_static(b"forkline"))), ("empty".into(), None)]);
        Ok(())
    }
}

/// A record read back: key, value and headers, as text.
type ReadBack = (String, String, Vec<(String, Option<String>)>);

/// Read every record of `topic` from the start.
fn read_all(brokers: &str, topic: &str, want: usize) -> Vec<ReadBack> {
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("group.id", unique("reader"))
        .set("auto.offset.reset", "earliest")
        .create()
        .unwrap();
    consumer.subscribe(&[topic]).unwrap();
    let text = |b: Option<&[u8]>| String::from_utf8_lossy(b.unwrap_or_default()).into_owned();
    let mut out = Vec::new();
    let until = std::time::Instant::now() + Duration::from_secs(30);
    while out.len() < want && std::time::Instant::now() < until {
        if let Some(Ok(m)) = consumer.poll(Duration::from_millis(200)) {
            let headers = m
                .headers()
                .map(|h| h.iter().map(|h| (h.key.to_owned(), h.value.map(|v| text(Some(v))))).collect())
                .unwrap_or_default();
            out.push((text(m.key()), text(m.payload()), headers));
        }
    }
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_plan_publishes_each_record_on_with_its_key_and_headers() {
    let brokers = need_broker!();
    let (topic, out, out_async, group) = (unique("in"), unique("out"), unique("out-async"), unique("g"));
    for t in [&topic, &out, &out_async] {
        create_topic(&brokers, t, 2).await;
    }
    produce(&brokers, &topic, &records(2, 5, |p, i| format!("p{p}-{i}"))).await;
    let registry = Registry::builder()
        .decode::<Dec>("Dec")
        .module::<Tag>("Tag")
        .module::<forkline_kafka::Publish>("Publish")
        .encode::<Ack>("Ack")
        .terminal::<Answer>("Answer")
        .build()
        .unwrap();
    let plans = format!(
        "[plans.consume]\nroot = \"decode\"\nterminal = \"error\"\n\
         links = [\"decode -> tag\", \"tag -> publish\", \"publish -> also\", \"also -> ack\"]\n[plans.consume.nodes]\n\
         decode = {{ module = \"Dec\" }}\ntag = {{ module = \"Tag\" }}\n\
         publish = {{ module = \"Publish\", config = {{ service = \"events\", topic = \"{out}\" }} }}\n\
         also = {{ module = \"Publish\", config = {{ service = \"events\", topic = \"{out_async}\", wait = false }} }}\n\
         ack = {{ module = \"Ack\" }}\nerror = {{ module = \"Answer\" }}\n"
    );
    let settings = forkline_kafka::ProducerSettings { brokers: brokers.clone(), producers: 2, client: BTreeMap::new() };
    let producer = forkline_kafka::KafkaProducer::new("events", &settings).unwrap();
    let services = ServiceRegistry::new().with("events", producer.clone());
    let engine = Arc::new(
        Engine::with_services(
            Arc::new(registry),
            &forkline_plan::PlansFile::from_toml_str(&plans).unwrap(),
            Arc::new(services),
        )
        .unwrap(),
    );
    let source = start(&section(&brokers, &group, &topic, ""), engine, Duration::from_secs(10));
    wait_for(60, "the commits", || committed(&brokers, &group, &topic, 2) == [5, 5]).await;
    source.stop().await;
    producer.flush(Duration::from_secs(10));

    let mut sent = read_all(&brokers, &out, 10);
    sent.sort();
    assert_eq!(sent.len(), 10);
    assert_eq!((sent[0].0.as_str(), sent[0].1.as_str()), ("p0-0", "p0-0"), "keyed by the value");
    assert_eq!(sent[0].2, [("seen-by".to_owned(), Some("forkline".to_owned())), ("empty".to_owned(), None)]);
    assert_eq!(read_all(&brokers, &out_async, 10).len(), 10, "sent without waiting, still sent");

    // The source counted them.
    let mut metrics = prometheus_client::registry::Registry::default();
    forkline_kafka::metrics::register(&mut metrics);
    let mut text = String::new();
    prometheus_client::encoding::text::encode(&mut text, &metrics).unwrap();
    let ok = format!("forkline_kafka_records_total{{source=\"{group}\",topic=\"{topic}\",outcome=\"ok\"}} 10");
    assert!(text.contains(&ok), "{text}");
}

/// Each batch run, and each record a `Score` run saw.
#[derive(Default)]
struct Batches {
    runs: Mutex<Vec<Vec<i64>>>,
    totals: Mutex<Vec<u64>>,
}

forkline_macros::interface! {
    #[forkline(crate = forkline_core)]
    pub struct BatchIo { read records: Vec<forkline_kafka::KafkaRecord>, engraved total: u64 }
}

/// Logs each batch's offsets. A batch with `fail-once` fails the first time
/// it is seen; one with `always-fail` always fails.
struct RunBatch;
impl Build for RunBatch {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Module for RunBatch {
    type Io<'a> = BatchIo<'a>;
    async fn call(&self, cx: &Ctx, mut io: BatchIo<'_>) -> Result<(), NodeError> {
        let log = cx.service::<Arc<Batches>>("batches")?;
        let offsets: Vec<i64> = io.records().iter().map(|r| r.offset).collect();
        let seen_before = log.runs.lock().unwrap().contains(&offsets);
        log.runs.lock().unwrap().push(offsets.clone());
        let has = |v: &str| io.records().iter().any(|r| r.value.as_deref() == Some(v.as_bytes()));
        if has("always-fail") || (has("fail-once") && !seen_before) {
            return Err(NodeError::new(ErrorKind::Module, "batch refused"));
        }
        io.set_total(offsets.len() as u64);
        Ok(())
    }
}

forkline_macros::interface! {
    #[forkline(crate = forkline_core)]
    pub struct ScoreIo { read record: forkline_kafka::KafkaRecord, engraved score: u64 }
}

/// A record's score is its value's length; `fail` fails.
struct Score;
impl Build for Score {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Module for Score {
    type Io<'a> = ScoreIo<'a>;
    async fn call(&self, _: &Ctx, mut io: ScoreIo<'_>) -> Result<(), NodeError> {
        let value = io.record().value.clone().unwrap_or_default();
        if value.as_ref() == b"fail" {
            return Err(NodeError::new(ErrorKind::Module, "no score"));
        }
        io.set_score(value.len() as u64);
        Ok(())
    }
}

forkline_macros::interface! {
    #[forkline(crate = forkline_core)]
    pub struct SumIo { read scores: Vec<u64>, read bad: Vec<forkline_core::ElementFailure>, engraved total: u64 }
}

/// Adds the scores up: one write per batch.
struct Sum;
impl Build for Sum {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Module for Sum {
    type Io<'a> = SumIo<'a>;
    async fn call(&self, cx: &Ctx, mut io: SumIo<'_>) -> Result<(), NodeError> {
        let total: u64 = io.scores().iter().sum::<u64>() * 1000 + io.bad().len() as u64;
        cx.service::<Arc<Batches>>("batches")?.totals.lock().unwrap().push(total);
        io.set_total(total);
        Ok(())
    }
}

fn batch_engine(log: &Arc<Batches>) -> Arc<Engine> {
    let registry = Registry::builder()
        .module::<RunBatch>("RunBatch")
        .module::<Score>("Score")
        .module::<Sum>("Sum")
        .build()
        .unwrap();
    let plans = r#"
        [plans.batch]
        inputs = ["records"]
        root = "run"
        [plans.batch.nodes]
        run = { module = "RunBatch" }

        [plans.score]
        inputs = ["record"]
        outputs = ["score"]
        root = "s"
        [plans.score.nodes]
        s = { module = "Score" }

        [plans.scored]
        inputs = ["records"]
        root = "each"
        links = ["each -> sum"]
        [plans.scored.nodes]
        each = { for_each = "records", as = "record", plan = "score", outputs = { score = "scores" },
                 concurrency = 4, on_error = "collect", failed = "bad" }
        sum  = { module = "Sum" }
    "#;
    let services = ServiceRegistry::new().with("batches", log.clone());
    Arc::new(
        Engine::with_services(
            Arc::new(registry),
            &forkline_plan::PlansFile::from_toml_str(plans).unwrap(),
            Arc::new(services),
        )
        .unwrap(),
    )
}

const BATCH: &str =
    "batch = { max_records = 10, max_wait_ms = 300 }\nretry = { attempts = 3, backoff_ms = 10, max_backoff_ms = 20 }\n";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn batches_hold_at_most_max_records_and_each_record_runs_once() {
    let brokers = need_broker!();
    let (topic, group) = (unique("batches"), unique("g"));
    create_topic(&brokers, &topic, 1).await;
    produce(&brokers, &topic, &records(1, 25, |_, i| format!("v{i}"))).await;
    let log = Arc::new(Batches::default());
    let source =
        start(&section_for(&brokers, &group, &topic, "batch", BATCH), batch_engine(&log), Duration::from_secs(10));
    wait_for(60, "the commit", || committed(&brokers, &group, &topic, 1) == [25]).await;
    source.stop().await;
    let runs = log.runs.lock().unwrap().clone();
    assert!(runs.iter().all(|b| !b.is_empty() && b.len() <= 10), "{runs:?}");
    assert!(runs.iter().any(|b| b.len() == 10), "full batches: {runs:?}");
    let all: Vec<i64> = runs.concat();
    assert_eq!(all, (0..25).collect::<Vec<_>>(), "each record once, in offset order");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_batch_is_retried_whole() {
    let brokers = need_broker!();
    let (topic, group) = (unique("retry"), unique("g"));
    create_topic(&brokers, &topic, 1).await;
    let mut recs = records(1, 5, |_, i| format!("v{i}"));
    recs[2].2 = "fail-once".into();
    produce(&brokers, &topic, &recs).await;
    let log = Arc::new(Batches::default());
    let source =
        start(&section_for(&brokers, &group, &topic, "batch", BATCH), batch_engine(&log), Duration::from_secs(10));
    wait_for(60, "the commit", || committed(&brokers, &group, &topic, 1) == [5]).await;
    source.stop().await;
    let runs = log.runs.lock().unwrap().clone();
    assert_eq!(runs, [vec![0, 1, 2, 3, 4], vec![0, 1, 2, 3, 4]], "the same batch, twice");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_that_keeps_failing_sends_every_record_to_the_dead_letter_topic() {
    let brokers = need_broker!();
    let (topic, dlq, group) = (unique("doomed"), unique("dlq"), unique("g"));
    create_topic(&brokers, &topic, 1).await;
    create_topic(&brokers, &dlq, 1).await;
    let mut recs = records(1, 4, |_, i| format!("v{i}"));
    recs[1].2 = "always-fail".into();
    produce(&brokers, &topic, &recs).await;
    let log = Arc::new(Batches::default());
    let extra = format!("{BATCH}dead_letter = \"{dlq}\"\n");
    let source =
        start(&section_for(&brokers, &group, &topic, "batch", &extra), batch_engine(&log), Duration::from_secs(10));
    wait_for(60, "the commit", || committed(&brokers, &group, &topic, 1) == [4]).await;
    source.stop().await;
    assert_eq!(log.runs.lock().unwrap().len(), 3, "three attempts");
    let dead = read_all(&brokers, &dlq, 4);
    let values: Vec<&str> = dead.iter().map(|d| d.1.as_str()).collect();
    assert_eq!(values, ["v0", "always-fail", "v2", "v3"]);
    let message = dead[0].2.iter().find(|(k, _)| k == "forkline-error-message").and_then(|(_, v)| v.clone());
    assert_eq!(message.as_deref(), Some("node `run`: batch refused"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_plan_runs_each_record_then_writes_once() {
    let brokers = need_broker!();
    let (topic, group) = (unique("scored"), unique("g"));
    create_topic(&brokers, &topic, 1).await;
    let recs: Vec<(i32, String, String)> =
        ["a", "bb", "fail", "ccc"].iter().map(|v| (0, "k".to_owned(), (*v).to_owned())).collect();
    produce(&brokers, &topic, &recs).await;
    let log = Arc::new(Batches::default());
    let extra = "batch = { max_records = 4, max_wait_ms = 2000 }\n";
    let source =
        start(&section_for(&brokers, &group, &topic, "scored", extra), batch_engine(&log), Duration::from_secs(10));
    wait_for(60, "the commit", || committed(&brokers, &group, &topic, 1) == [4]).await;
    source.stop().await;
    // One batch: scores 1 + 2 + 3, and one failed record collected.
    assert_eq!(*log.totals.lock().unwrap(), [6 * 1000 + 1]);
}
