//! The book's plans pass every check `serve` runs, and do what the book says.

#![allow(missing_docs, clippy::unwrap_used, clippy::expect_used)]

use std::path::Path;
use std::sync::Arc;

use forkline::engine::{Engine, Request};
use forkline::plan::PlansFile;
use forkline::{Pool, ServiceRegistry, Status};
use forkline_docs_snippets::registry;
use forkline_server::cli::App;

fn file(name: &str) -> String {
    format!("{}/{name}", env!("CARGO_MANIFEST_DIR"))
}

#[test]
fn the_books_plans_pass_every_check() {
    App::new(registry().unwrap()).assert_files_valid(Some(Path::new(&file("server.toml"))), file("plans.toml"), None);
}

// ANCHOR: engine
fn engine() -> Engine {
    let plans = PlansFile::load(file("plans.toml")).unwrap();
    let services = ServiceRegistry::new().with_pool("pricing", Pool::new("pricing", 2, 16).unwrap());
    Engine::with_services(Arc::new(registry().unwrap()), &plans, Arc::new(services)).unwrap()
}

async fn call(plan: &str, body: &str) -> (Status, serde_json::Value) {
    let reply = engine().call(plan, Request::in_process(body.to_owned())).await.unwrap();
    (reply.status, serde_json::from_slice(&reply.body).unwrap())
}

const ORDER: &str =
    r#"{"id":"A1","flag":2,"items":[{"sku":"tea","quantity":2,"unit_cents":350}],"notify":["sms","email"]}"#;

#[tokio::test]
async fn quote_takes_the_branch_the_flag_picks() {
    let (status, body) = call("quote", ORDER).await;
    assert_eq!(status, Status::Ok);
    assert_eq!(body["price_cents"], 700 + 1499); // express
    let (_, body) = call("quote", &ORDER.replace(r#""flag":2"#, r#""flag":1"#)).await;
    assert_eq!(body["price_cents"], 700 + 499);
}
// ANCHOR_END: engine

#[tokio::test]
async fn a_bad_flag_is_a_bad_request_answered_by_the_terminal() {
    let (status, body) = call("quote", &ORDER.replace(r#""flag":2"#, r#""flag":7"#)).await;
    assert_eq!(status, Status::Error(forkline::ErrorKind::BadRequest));
    assert_eq!(body["error"], "bad_request");
    assert_eq!(body["node"], "route");
}

#[tokio::test]
async fn notify_runs_every_listed_channel_and_joins_the_receipts() {
    let (status, body) = call("notify", ORDER).await;
    assert_eq!(status, Status::Ok);
    assert_eq!(body["price_cents"], 700 + 499);
    assert_eq!(body["receipts"], serde_json::json!(["email: order A1", "sms: order A1"]));
    // No channel: `receipts` never runs, and `collect` merges `price` alone.
    let (status, body) = call("notify", &ORDER.replace(r#"["sms","email"]"#, "[]")).await;
    assert_eq!(status, Status::Ok);
    assert_eq!(body["price_cents"], 700 + 499);
    assert_eq!(body["receipts"], serde_json::json!([]));
}

#[tokio::test]
async fn checkout_prices_through_the_subplan_on_the_pool() {
    let (status, body) = call("checkout", ORDER).await;
    assert_eq!(status, Status::Ok);
    assert_eq!(body["price_cents"], 700);
}

#[tokio::test]
async fn cart_quote_prices_each_item_through_the_called_plans() {
    let (status, body) = call("cart_quote", ORDER).await;
    assert_eq!(status, Status::Ok);
    assert_eq!(body["price_cents"], 700, "one item: no discount");
    let three = ORDER.replace(
        r#"[{"sku":"tea","quantity":2,"unit_cents":350}]"#,
        r#"[{"sku":"tea","quantity":2,"unit_cents":350},{"sku":"cake","quantity":1,"unit_cents":400},{"sku":"jam","quantity":1,"unit_cents":300}]"#,
    );
    let (_, body) = call("cart_quote", &three).await;
    assert_eq!(body["price_cents"], (700 + 400 + 300) * 9 / 10);
}

// ANCHOR: called
#[tokio::test]
async fn price_item_prices_one_item() {
    use forkline_docs_snippets::Item;
    use forkline_testkit::{inputs, run_called_plan};

    let tea = Item { sku: "tea".into(), quantity: 2, unit_cents: 350 };
    let out = run_called_plan(&engine(), "price_item", inputs! { item: tea, discount_percent: 10u64 }).await.unwrap();
    assert_eq!(out.get::<u64>("line_cents"), Some(&630));
}
// ANCHOR_END: called

#[test]
fn the_kv_kind_builds_from_services_toml() {
    let services = forkline_services::ServicesFile::from_toml_str(
        "[services.sessions]\nkind = \"kv\"\naddr = \"10.0.0.5:6379\"\nprefix = \"s:\"\ntimeout_ms = 20\n",
    )
    .unwrap();
    let mut built = ServiceRegistry::new();
    forkline_docs_snippets::kinds::service_kinds().build_into(&services, &mut built).unwrap();
    let kv: forkline_docs_snippets::kinds::KvClient = built.get("sessions").unwrap();
    assert_eq!(kv.prefix, "s:");
}

#[test]
fn the_kafka_samples_pass_every_check() {
    use forkline_server::source::Source;
    let here = file("kafka");
    let plans = PlansFile::load(format!("{here}/plans.toml")).unwrap();
    let services = forkline_services::ServicesFile::load(format!("{here}/services.toml")).unwrap();
    // Building a producer needs no broker: librdkafka connects in the background.
    let mut registry = ServiceRegistry::new();
    forkline_services::ServiceKinds::default()
        .register("kafka", forkline_kafka::producer)
        .build_into(&services, &mut registry)
        .unwrap();
    let modules = forkline_docs_snippets::kafka::registry().unwrap();
    let engine = Engine::with_services(Arc::new(modules), &plans, Arc::new(registry)).unwrap();
    let text = std::fs::read_to_string(format!("{here}/server.toml")).unwrap();
    let config = forkline_server::ServerConfig::from_toml_str_with(&text, &["kafka"]).unwrap();
    let served = forkline_kafka::source().check(&config.sections["kafka"], &engine).unwrap();
    assert_eq!(served, ["process_order", "count_clicks"]);
}

#[tokio::test]
async fn count_clicks_counts_each_batch_and_collects_the_unreadable_clicks() {
    use forkline_kafka::KafkaRecord;
    use forkline_testkit::{inputs, run_called_plan};
    let modules = forkline_docs_snippets::kafka::registry().unwrap();
    let plans = PlansFile::load(format!("{}/plans.toml", file("kafka"))).unwrap();
    let mut services = ServiceRegistry::new();
    let settings =
        forkline_kafka::ProducerSettings { brokers: "127.0.0.1:1".into(), producers: 1, client: Default::default() };
    services.insert("events", forkline_kafka::KafkaProducer::new("events", &settings).unwrap());
    let engine = Engine::with_services(Arc::new(modules), &plans, Arc::new(services)).unwrap();
    let records: Vec<KafkaRecord> = ["ad-1", "ad-2", "", "ad-1"]
        .iter()
        .enumerate()
        .map(|(i, v)| KafkaRecord::new("clicks", 0, i as i64, *v))
        .collect();
    let out = run_called_plan(&engine, "count_clicks", inputs! { records: records }).await.unwrap();
    let counts = out.get::<std::collections::BTreeMap<String, u64>>("counts").unwrap();
    assert_eq!(counts.iter().map(|(k, v)| (k.as_str(), *v)).collect::<Vec<_>>(), [("ad-1", 2), ("ad-2", 1)]);
}

#[tokio::test]
async fn process_order_publishes_a_receipt_and_acknowledges() {
    use forkline::{KafkaMeta, Protocol, RequestEnv};
    let modules = forkline_docs_snippets::kafka::registry().unwrap();
    // The plan's encode node answers with an empty success: the record is done.
    // (Here `events` sends to a broker nobody runs, without waiting.)
    let settings =
        forkline_kafka::ProducerSettings { brokers: "127.0.0.1:1".into(), producers: 1, client: Default::default() };
    let producer = forkline_kafka::KafkaProducer::new("events", &settings).unwrap();
    let services = ServiceRegistry::new().with("events", producer);
    let text = std::fs::read_to_string(format!("{}/plans.toml", file("kafka")))
        .unwrap()
        .replace("topic = \"receipts\" }", "topic = \"receipts\", wait = false }");
    let plans_nowait = PlansFile::from_toml_str(&text).unwrap();
    let engine = Engine::with_services(Arc::new(modules), &plans_nowait, Arc::new(services)).unwrap();
    let mut env = RequestEnv::new(Protocol::Kafka, tokio::time::Instant::now());
    env.route = "orders".into();
    env.kafka = Some(Arc::new(KafkaMeta::new("orders", 3, 1234)));
    let reply = engine.call("process_order", Request { body: ORDER.into(), env }).await.unwrap();
    assert_eq!(reply.status, Status::Ok);
    assert!(reply.body.is_empty());
}
