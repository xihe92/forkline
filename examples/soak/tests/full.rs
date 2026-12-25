//! `full` end to end, through the HTTP and gRPC listeners and the orders
//! backend: every answer passes `check`, and every case comes up, the rare
//! ones included. A bug in the engine's forks, joins, calls or cancellation
//! shows here as a `soak check failed` (or a missing case), as it would in
//! the soak.

#![allow(missing_docs, clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use forkline::engine::Engine;
use forkline::plan::PlansFile;
use forkline_server::{Bound, BoundServer, ServerConfig};
use forkline_services::{ServiceKinds, ServicesFile};
use forkline_soak::{counters, model};
use serde_json::Value;
use tokio_util::sync::CancellationToken;

const ITEMS: &str = r#"[{"sku":"tea","qty":2},{"sku":"cup","qty":1},{"sku":"pot","qty":1},{"sku":"mat","qty":3}]"#;

async fn backend() -> std::net::SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, forkline_orders::backend::router()).await.unwrap() });
    addr
}

/// The soak server on free ports, serving until the test ends; returns its
/// HTTP address.
async fn server() -> std::net::SocketAddr {
    let backend = backend().await;
    // The gRPC port must be known before the engine is built, since `full`
    // calls it: take a free one.
    let grpc = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    let config = ServerConfig::from_toml_str(&format!(
        "[[http]]\naddr = \"127.0.0.1:0\"\nroutes = {{ \"/full\" = \"full\", \"/soak/stats\" = \"stats\" }}\n\
         [[grpc]]\naddr = \"{grpc}\"\nmethods = {{ Stock = \"stock\" }}\n[pools.cpu]\nthreads = 2\n"
    ))
    .unwrap();
    let services = format!(
        "[services.prices]\nkind = \"http\"\nurl = \"http://{backend}/\"\ntimeout_ms = 1000\n\
         [services.shipping]\nkind = \"http\"\nurl = \"http://{backend}/\"\ntimeout_ms = 1000\n\
         [services.self]\nkind = \"grpc\"\nurl = \"http://{grpc}\"\ntimeout_ms = 1000\n"
    );
    let mut registry = ServiceKinds::default().build(&ServicesFile::from_toml_str(&services).unwrap()).unwrap();
    for (name, pool) in config.build_pools().unwrap() {
        registry.insert_pool(name, pool);
    }
    let plans = PlansFile::from_toml_str(include_str!("../plans.toml")).unwrap();
    let engine =
        Engine::with_services(Arc::new(forkline_soak::registry().unwrap()), &plans, Arc::new(registry)).unwrap();
    let bound = BoundServer::bind(&config, Arc::new(engine)).await.unwrap();
    let addr = bound.bound().iter().find_map(|b| if let Bound::Http(a) = b { Some(*a) } else { None }).unwrap();
    tokio::spawn(bound.run(CancellationToken::new()));
    addr
}

async fn full(client: &reqwest::Client, addr: std::net::SocketAddr, seed: u64) -> Value {
    let body = format!(r#"{{"items":{ITEMS},"postcode":"10115","seed":{seed}}}"#);
    let res = client.post(format!("http://{addr}/full")).body(body).send().await.unwrap();
    let status = res.status();
    let text = res.text().await.unwrap();
    assert_eq!(status, 200, "seed {seed}: {text}");
    serde_json::from_str(&text).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_answer_checks_out_and_every_case_comes_up() {
    let addr = server().await;
    let client = reqwest::Client::new();
    // 600 seeds cover every case many times over, bar the overrun (one in
    // 2048): add a seed that overruns.
    let overrun = (0..).find(|s| model::audit_overruns(*s)).unwrap();
    let seeds: Vec<u64> = (0..600).chain([overrun]).collect();
    let mut tasks = Vec::new();
    for chunk in seeds.chunks(50) {
        let (client, chunk) = (client.clone(), chunk.to_vec());
        tasks.push(tokio::spawn(async move {
            for seed in chunk {
                let reply = full(&client, addr, seed).await;
                let want = model::expected(&serde_json::from_str::<Vec<_>>(ITEMS).unwrap(), "10115", seed);
                assert_eq!(reply["total_cents"], want.total_cents, "seed {seed}");
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    // Let the detached audits finish, and the overrun reach its deadline.
    tokio::time::sleep(Duration::from_millis(400)).await;

    let n = seeds.len() as u64;
    let get = |c: &std::sync::atomic::AtomicU64| c.load(Ordering::Relaxed);
    assert_eq!(get(&counters::CHECK_FAILURES), 0);
    assert_eq!(get(&counters::MIRRORS_STARTED), 3 * n, "every mirror starts");
    assert!(get(&counters::MIRRORS_FINISHED) < 2 * n, "the partial join cancels losing mirrors");
    assert_eq!(get(&counters::AUDITS_STARTED), n, "every request starts its detached audit");
    assert_eq!(get(&counters::AUDITS_FINISHED), n - 1, "every audit but the overrun finishes");
    assert_eq!((get(&counters::OVERRUNS_STARTED), get(&counters::OVERRUNS_FINISHED)), (1, 0), "cut at the deadline");
    for (name, c) in [
        ("empty multibranch", &counters::EMPTY_CHOICES),
        ("collected failure", &counters::COLLECTED_FAILURES),
        ("fx fallback", &counters::FX_FALLBACKS),
    ] {
        assert!(get(c) > 0, "no {name} in {n} requests");
    }
    let stats = client.post(format!("http://{addr}/soak/stats")).send().await.unwrap().text().await.unwrap();
    let stats: Value = serde_json::from_str(&stats).unwrap();
    assert_eq!(stats["audits_started"], n, "{stats}");
}

#[test]
fn the_model_covers_every_case() {
    // Over 600 seeds the model itself picks every arm: so a plan that never
    // takes one would fail `check`, not pass by luck.
    let items: Vec<forkline_orders::Item> = serde_json::from_str(ITEMS).unwrap();
    let all: Vec<_> = (0..600).map(|s| model::expected(&items, "10115", s)).collect();
    assert!(
        all.iter().any(|e| e.receipts.is_none())
            && all.iter().any(|e| e.receipts.as_ref().is_some_and(|r| r.len() == 3))
    );
    assert!(all.iter().any(|e| !e.failed.is_empty()) && all.iter().any(|e| e.rate.1));
    assert!(all.iter().any(|e| e.shipping.1 == 1) && all.iter().any(|e| e.shipping.1 == 3));
    assert!((0..600).any(|s| items.iter().any(|i| model::priced_remotely(s, &i.sku))));
    assert!((0..600).any(|s| items.iter().any(|i| !model::priced_remotely(s, &i.sku))));
}
