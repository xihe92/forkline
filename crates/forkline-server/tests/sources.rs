//! Sources besides the listeners: what the server does with one, shown with
//! a fake source.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]

mod common;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::{plans, registry};
use forkline_core::node::BoxFuture;
use forkline_engine::Engine;
use forkline_server::source::{RunningSource, Source};
use forkline_server::{Bound, BoundServer, Hooks, ServerConfig};
use tokio_util::sync::CancellationToken;

/// What the fake source shares with the test.
#[derive(Debug, Default)]
struct Shared {
    problems: Mutex<Vec<String>>,
    stopped: AtomicBool,
    drained: AtomicBool,
}

/// Reads `[fake]` with a `plan` key; runs until stopped, then takes half the
/// drain time to finish.
#[derive(Debug, Clone, Default)]
struct Fake(Arc<Shared>);

impl Source for Fake {
    fn section(&self) -> &'static str {
        "fake"
    }

    fn check(&self, section: &toml::Value, engine: &Engine) -> Result<Vec<String>, Vec<String>> {
        let plan = section.get("plan").and_then(toml::Value::as_str).unwrap_or_default().to_owned();
        if engine.has_plan(&plan) { Ok(vec![plan]) } else { Err(vec![format!("unknown plan `{plan}`")]) }
    }

    fn start(&self, _: &toml::Value, _: Arc<Engine>) -> Result<Arc<dyn RunningSource>, String> {
        Ok(Arc::new(self.clone()))
    }
}

impl RunningSource for Fake {
    fn run(self: Arc<Self>, stop: CancellationToken, drain: Duration) -> BoxFuture<'static, Result<(), String>> {
        Box::pin(async move {
            stop.cancelled().await;
            self.0.stopped.store(true, Ordering::SeqCst);
            tokio::time::sleep(drain / 2).await;
            self.0.drained.store(true, Ordering::SeqCst);
            Ok(())
        })
    }

    fn problems(&self) -> Vec<String> {
        self.0.problems.lock().unwrap().clone()
    }

    fn describe(&self) -> serde_json::Value {
        serde_json::json!({ "kind": "fake", "stopped": self.0.stopped.load(Ordering::SeqCst) })
    }
}

fn hooks(fake: &Fake) -> Hooks {
    Hooks { sources: vec![Arc::new(fake.clone())], ..Hooks::default() }
}

const CONFIG: &str = "[fake]\nplan = \"p\"\n[admin]\naddr = \"127.0.0.1:0\"\n[shutdown]\ndrain_timeout_ms = 400\n";

#[tokio::test]
async fn a_server_with_only_a_source_runs_reports_and_drains_it() {
    let engine = Arc::new(Engine::new(registry(), &plans(&[("p", "", 0, 1000)])).unwrap());
    let fake = Fake::default();
    let config = ServerConfig::from_toml_str_with(CONFIG, &["fake"]).unwrap();
    assert!(config.http.is_empty(), "no listener: the source is enough");
    let server = BoundServer::bind_with(&config, engine.clone(), hooks(&fake)).await.unwrap();
    let admin = server.bound().iter().find_map(|b| if let Bound::Admin(a) = b { Some(*a) } else { None }).unwrap();
    let shutdown = CancellationToken::new();
    let task = tokio::spawn(server.run(shutdown.clone()));
    let get = |path: &str| reqwest::get(format!("http://{admin}{path}"));

    assert_eq!(get("/readyz").await.unwrap().status(), 200);
    fake.0.problems.lock().unwrap().push("partition orders/3 stopped".into());
    let res = get("/readyz").await.unwrap();
    assert_eq!(res.status(), 503);
    assert_eq!(res.text().await.unwrap(), "partition orders/3 stopped");
    let described: serde_json::Value =
        serde_json::from_str(&get("/admin/sources").await.unwrap().text().await.unwrap()).unwrap();
    assert_eq!(described, serde_json::json!([{ "kind": "fake", "stopped": false }]));

    // The plan the source runs must stay.
    let err = engine.reload(&plans(&[("q", "", 0, 1000)])).unwrap_err();
    assert_eq!(err.to_string(), "plan `p`: is served by a listener, so the new configuration must keep it");

    shutdown.cancel();
    task.await.unwrap().unwrap();
    assert!(fake.0.stopped.load(Ordering::SeqCst) && fake.0.drained.load(Ordering::SeqCst), "the server waited");
}

#[tokio::test]
async fn a_source_section_needs_its_source_and_passing_checks() {
    let engine = Arc::new(Engine::new(registry(), &plans(&[("p", "", 0, 1000)])).unwrap());
    // Without the source registered, the section is an unknown key.
    let err = ServerConfig::from_toml_str(CONFIG).unwrap_err();
    assert!(err.contains("unknown field `fake`"), "{err}");
    // With it, its checks run at bind.
    let config = ServerConfig::from_toml_str_with(&CONFIG.replace("\"p\"", "\"ghost\""), &["fake"]).unwrap();
    let err = BoundServer::bind_with(&config, engine.clone(), hooks(&Fake::default())).await.unwrap_err();
    assert_eq!(err.to_string(), "server config: fake: unknown plan `ghost`");
    // A source registered but not configured doesn't count as a listener.
    let config = ServerConfig::from_toml_str_with("[admin]\naddr = \"127.0.0.1:0\"\n", &["fake"]).unwrap();
    let err = BoundServer::bind_with(&config, engine, hooks(&Fake::default())).await.unwrap_err();
    assert!(err.to_string().contains("no listeners configured"), "{err}");
}
