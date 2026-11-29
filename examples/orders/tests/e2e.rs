//! The order quote service end to end against wiremock backends, through the
//! engine and through the real HTTP server.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]

use std::sync::Arc;
use std::time::Duration;

use forkline::engine::{Engine, Request};
use forkline::plan::PlansFile;
use forkline::{ErrorKind, Status};
use forkline_server::{Bound, BoundServer, ServerConfig};
use forkline_services::{ServiceKinds, ServicesFile};
use serde_json::Value;
use tokio_util::sync::CancellationToken;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const ORDER: &str = r#"{"items": [{"sku": "tea", "qty": 2}, {"sku": "cake", "qty": 1}], "postcode": "10115"}"#;

/// Both backends on one mock server, with prices for the test order.
async fn backends() -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/prices/tea,cake"))
        .respond_with(ResponseTemplate::new(200).set_body_string("tea 350\ncake 420\n"))
        .mount(&server)
        .await;
    server
}

fn engine(server: &MockServer) -> Engine {
    let plans = PlansFile::from_toml_str(include_str!("../plans.toml")).unwrap();
    let url = server.uri();
    let services = format!(
        r#"
        [services.prices]
        kind = "http"
        url = "{url}"
        timeout_ms = 30
        [services.shipping]
        kind = "http"
        url = "{url}"
        timeout_ms = 40
        retries = 1
        "#
    );
    let services = ServiceKinds::default().build(&ServicesFile::from_toml_str(&services).unwrap()).unwrap();
    Engine::with_services(Arc::new(forkline_orders::registry().unwrap()), &plans, Arc::new(services)).unwrap()
}

async fn quote(e: &Engine, body: &str) -> (Status, Value) {
    let reply = e.call("quote", Request::in_process(body.to_owned())).await.unwrap();
    assert_eq!(reply.headers.get("content-type").unwrap(), "application/json");
    (reply.status, serde_json::from_slice(&reply.body).unwrap())
}

#[tokio::test]
async fn standard_orders_fork_branch_and_join() {
    let server = backends().await;
    Mock::given(path("/shipping/standard/10115"))
        .respond_with(ResponseTemplate::new(200).set_body_string("490 3"))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(path("/shipping/express/10115"))
        .respond_with(ResponseTemplate::new(200))
        .expect(0)
        .mount(&server)
        .await;

    let (status, json) = quote(&engine(&server), ORDER).await;
    assert_eq!(status, Status::Ok, "{json}");
    assert_eq!(json["delivery"], "standard");
    assert_eq!(json["subtotal_cents"], 2 * 350 + 420);
    assert_eq!(json["shipping_cents"], 490);
    assert_eq!(json["total_cents"], 2 * 350 + 420 + 490);
    assert_eq!(json["arrives_in"], "3 days");
}

#[tokio::test]
async fn express_orders_take_the_other_arm() {
    let server = backends().await;
    Mock::given(path("/shipping/express/10115"))
        .respond_with(ResponseTemplate::new(200).set_body_string("1250 1"))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(path("/shipping/standard/10115"))
        .respond_with(ResponseTemplate::new(200))
        .expect(0)
        .mount(&server)
        .await;

    let order = ORDER.replace(r#""postcode""#, r#""delivery": "express", "postcode""#);
    let (status, json) = quote(&engine(&server), &order).await;
    assert_eq!(status, Status::Ok, "{json}");
    assert_eq!((json["delivery"].as_str(), json["total_cents"].as_u64()), (Some("express"), Some(1120 + 1250)));
    assert_eq!(json["arrives_in"], "1 day");
}

#[tokio::test]
async fn bad_requests_are_400s_with_a_json_body() {
    let server = backends().await;
    let e = engine(&server);
    let (status, json) = quote(&e, "not json").await;
    assert_eq!(status, Status::Error(ErrorKind::BadRequest));
    assert_eq!((json["error"].as_str(), json["node"].as_str()), (Some("bad_request"), Some("decode")));

    let (status, json) = quote(&e, &ORDER.replace(r#""postcode""#, r#""delivery": "drone", "postcode""#)).await;
    assert_eq!(status, Status::Error(ErrorKind::BadRequest));
    assert_eq!(json["node"], "route");
}

#[tokio::test]
async fn a_flaky_backend_is_retried() {
    let server = backends().await;
    Mock::given(path("/shipping/standard/10115"))
        .respond_with(ResponseTemplate::new(503))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(path("/shipping/standard/10115"))
        .respond_with(ResponseTemplate::new(200).set_body_string("490 3"))
        .mount(&server)
        .await;
    let (status, json) = quote(&engine(&server), ORDER).await;
    assert_eq!(status, Status::Ok, "the shipping service retries once: {json}");
    assert_eq!(json["shipping_cents"], 490);
}

#[tokio::test]
async fn a_slow_backend_hits_its_service_timeout() {
    // `prices` has a 30 ms timeout and no retries.
    let server = MockServer::start().await;
    Mock::given(path("/prices/tea,cake"))
        .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_millis(300)))
        .mount(&server)
        .await;
    Mock::given(path("/shipping/standard/10115"))
        .respond_with(ResponseTemplate::new(200).set_body_string("490 3"))
        .mount(&server)
        .await;
    let (status, json) = quote(&engine(&server), ORDER).await;
    assert_eq!(status, Status::Error(ErrorKind::Module), "{json}");
    assert_eq!(json["node"], "price");
    assert_eq!(json["message"], "service `prices`: timeout: attempt timed out");
}

#[tokio::test]
async fn the_plan_budget_caps_everything() {
    let server = MockServer::start().await;
    // No service timeout on `prices`, so only the plan's 80 ms budget stops it.
    Mock::given(path("/prices/tea,cake"))
        .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_millis(500)))
        .mount(&server)
        .await;
    Mock::given(path("/shipping/standard/10115"))
        .respond_with(ResponseTemplate::new(200).set_body_string("490 3"))
        .mount(&server)
        .await;
    let plans = PlansFile::from_toml_str(include_str!("../plans.toml")).unwrap();
    let services = format!(
        "[services.prices]\nkind = \"http\"\nurl = \"{u}\"\n[services.shipping]\nkind = \"http\"\nurl = \"{u}\"\n",
        u = server.uri()
    );
    let services = ServiceKinds::default().build(&ServicesFile::from_toml_str(&services).unwrap()).unwrap();
    let e = Engine::with_services(Arc::new(forkline_orders::registry().unwrap()), &plans, Arc::new(services)).unwrap();
    let started = std::time::Instant::now();
    let (status, json) = quote(&e, ORDER).await;
    assert_eq!(status, Status::Error(ErrorKind::Deadline), "a deadline, whichever timer fires first: {json}");
    assert!(json["message"].as_str().unwrap().contains("deadline"), "{json}");
    assert!(started.elapsed() < Duration::from_millis(300), "stopped near the 80 ms budget");
}

#[tokio::test]
async fn the_check_fails_without_services() {
    let plans = PlansFile::from_toml_str(include_str!("../plans.toml")).unwrap();
    let err = Engine::new(Arc::new(forkline_orders::registry().unwrap()), &plans).unwrap_err().to_string();
    assert_eq!(err.lines().count(), 3, "{err}");
    assert!(err.contains("node `price`: module `Pricing`: service `prices` is not registered"), "{err}");
}

#[tokio::test]
async fn through_the_http_server() {
    let server = backends().await;
    Mock::given(path("/shipping/standard/10115"))
        .respond_with(ResponseTemplate::new(200).set_body_string("490 3"))
        .mount(&server)
        .await;
    let config =
        ServerConfig::from_toml_str("[[http]]\naddr = \"127.0.0.1:0\"\nroutes = { \"/quote\" = \"quote\" }\n").unwrap();
    let bound = BoundServer::bind(&config, Arc::new(engine(&server))).await.unwrap();
    let Bound::Http(addr) = bound.bound()[0] else { panic!("no http listener") };
    let shutdown = CancellationToken::new();
    let task = tokio::spawn(bound.run(shutdown.clone()));

    let client = reqwest::Client::new();
    let res = client.post(format!("http://{addr}/quote")).body(ORDER).send().await.unwrap();
    assert_eq!(res.status(), 200);
    assert_eq!(res.headers()["content-type"], "application/json");
    let json: Value = serde_json::from_str(&res.text().await.unwrap()).unwrap();
    assert_eq!(json["total_cents"], 1610);

    let res = client.post(format!("http://{addr}/quote")).body("{").send().await.unwrap();
    assert_eq!(res.status(), 400);

    shutdown.cancel();
    task.await.unwrap().unwrap();
}
