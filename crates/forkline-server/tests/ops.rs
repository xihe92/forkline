//! Phase 4 gate: reload under load drops nothing; 2x overload keeps admitted
//! requests in budget and refuses the rest at once. Plus the admin API, the
//! TCP adapter and the graceful drain.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use common::{plans, read_frame, registry, send_frame, start};
use forkline_engine::Engine;
use forkline_server::{Hooks, Reloader};

fn percentile(sorted: &[Duration], p: f64) -> Duration {
    let rank = ((p / 100.0) * sorted.len() as f64).ceil() as usize;
    sorted[rank.clamp(1, sorted.len()) - 1]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reload_under_full_load_drops_zero_requests() {
    let engine = Arc::new(Engine::new(registry(), &plans(&[("p", "-a", 1, 1000)])).unwrap());
    let flip = Arc::new(AtomicBool::new(false));
    let reloader: Reloader = {
        let (engine, flip) = (engine.clone(), flip.clone());
        Arc::new(move || {
            let suffix = if flip.fetch_xor(true, Ordering::SeqCst) { "-a" } else { "-b" };
            engine.reload(&plans(&[("p", suffix, 1, 1000)])).map_err(|d| d.to_string())
        })
    };
    let s = start(
        "[[http]]\naddr = \"127.0.0.1:0\"\nroutes = { \"/p\" = \"p\" }\n[admin]\naddr = \"127.0.0.1:0\"\n",
        engine.clone(),
        Hooks { reloader: Some(reloader), ..Hooks::default() },
    )
    .await;

    let client = reqwest::Client::new();
    let stop = Arc::new(AtomicBool::new(false));
    let (ok, bad, seen_a, seen_b) = (
        Arc::new(AtomicU64::new(0)),
        Arc::new(AtomicU64::new(0)),
        Arc::new(AtomicU64::new(0)),
        Arc::new(AtomicU64::new(0)),
    );
    let mut workers = Vec::new();
    for _ in 0..32 {
        let (client, url, stop) = (client.clone(), s.http("/p"), stop.clone());
        let (ok, bad, seen_a, seen_b) = (ok.clone(), bad.clone(), seen_a.clone(), seen_b.clone());
        workers.push(tokio::spawn(async move {
            while !stop.load(Ordering::Relaxed) {
                match client.post(&url).body("x").send().await {
                    Ok(res) if res.status() == 200 => match res.text().await.as_deref() {
                        Ok("x-a") => {
                            seen_a.fetch_add(1, Ordering::Relaxed);
                            ok.fetch_add(1, Ordering::Relaxed);
                        }
                        Ok("x-b") => {
                            seen_b.fetch_add(1, Ordering::Relaxed);
                            ok.fetch_add(1, Ordering::Relaxed);
                        }
                        other => panic!("unexpected body {other:?}"),
                    },
                    _ => {
                        bad.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
        }));
    }

    let mut reloads = 0;
    let until = Instant::now() + Duration::from_millis(2000);
    while Instant::now() < until {
        let res = client.post(s.admin("/admin/reload")).send().await.unwrap();
        assert_eq!(res.status(), 200, "{:?}", res.text().await);
        reloads += 1;
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    stop.store(true, Ordering::Relaxed);
    for w in workers {
        w.await.unwrap();
    }
    let (ok, bad) = (ok.load(Ordering::Relaxed), bad.load(Ordering::Relaxed));
    println!("reloads {reloads}, requests ok {ok}, failed {bad}");
    assert_eq!(bad, 0, "no request failed across {reloads} reloads");
    assert!(reloads >= 50, "{reloads}");
    assert!(ok >= 1000, "{ok}");
    assert!(seen_a.load(Ordering::Relaxed) > 0 && seen_b.load(Ordering::Relaxed) > 0);
    assert_eq!(engine.snapshot().version, reloads + 1);
    drop(client);
    s.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn at_twice_the_admission_limit_admitted_requests_stay_in_budget_and_the_rest_are_refused_at_once() {
    const RED: usize = 40;
    const BUDGET_MS: u64 = 500;
    let engine =
        Arc::new(Engine::new(registry(), &plans(&[("slow", "", 100, BUDGET_MS), ("fast", "", 0, BUDGET_MS)])).unwrap());
    let s = start(
        &format!(
            "[[http]]\naddr = \"127.0.0.1:0\"\nroutes = {{ \"/slow\" = \"slow\", \"/fast\" = \"fast\" }}\n\
             [admission]\nred = {RED}\ngreen = {}\n",
            RED / 2
        ),
        engine,
        Hooks::default(),
    )
    .await;

    // One warm connection per client, so the burst measures the server, not TCP setup.
    let clients: Vec<reqwest::Client> = (0..2 * RED).map(|_| reqwest::Client::new()).collect();
    for c in &clients {
        assert_eq!(c.post(s.http("/fast")).body("w").send().await.unwrap().status(), 200);
    }

    let barrier = Arc::new(tokio::sync::Barrier::new(2 * RED));
    let mut tasks = Vec::new();
    for c in clients.clone() {
        let (url, barrier) = (s.http("/slow"), barrier.clone());
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            let started = Instant::now();
            let res = c.post(&url).body("x").send().await.unwrap();
            let status = res.status().as_u16();
            let _ = res.bytes().await;
            (status, started.elapsed())
        }));
    }
    let mut admitted = Vec::new();
    let mut refused = Vec::new();
    for t in tasks {
        let (status, took) = t.await.unwrap();
        match status {
            200 => admitted.push(took),
            503 => refused.push(took),
            other => panic!("unexpected status {other}"),
        }
    }
    admitted.sort_unstable();
    refused.sort_unstable();
    println!(
        "admitted {} (p50 {:?}, p99 {:?}), refused {} (p50 {:?}, p99 {:?}, max {:?})",
        admitted.len(),
        percentile(&admitted, 50.0),
        percentile(&admitted, 99.0),
        refused.len(),
        percentile(&refused, 50.0),
        percentile(&refused, 99.0),
        refused.last().unwrap()
    );
    assert!(admitted.len() <= RED, "never more than red admitted");
    assert_eq!(admitted.len() + refused.len(), 2 * RED);
    assert!(refused.len() >= RED, "the excess is refused");
    assert!(percentile(&admitted, 99.0) < Duration::from_millis(BUDGET_MS), "admitted p99 within the budget");
    // Refused at once, not after queueing behind the 100 ms requests. The
    // margin is for shared CI runners, where 5 ms did not always hold.
    assert!(percentile(&refused, 99.0) < Duration::from_millis(50), "refusals are immediate (client-observed)");

    // Admission resumes once the load is gone.
    let c = &clients[0];
    assert_eq!(c.post(s.http("/slow")).body("y").send().await.unwrap().status(), 200);
    drop(clients);
    s.stop().await;
}

#[tokio::test]
async fn the_admin_api() {
    let engine = Arc::new(Engine::new(registry(), &plans(&[("p", "-a", 0, 1000)])).unwrap());
    let calls = Arc::new(AtomicUsize::new(0));
    let reloader: Reloader = {
        let (engine, calls) = (engine.clone(), calls.clone());
        Arc::new(move || {
            if calls.fetch_add(1, Ordering::SeqCst) == 1 {
                return Err("plan `p`: something is wrong\nplan `p`: and something else".into());
            }
            engine.reload(&plans(&[("p", "-b", 0, 1000)])).map_err(|d| d.to_string())
        })
    };
    let s = start(
        "[[http]]\naddr = \"127.0.0.1:0\"\nroutes = { \"/p\" = \"p\" }\n[admin]\naddr = \"127.0.0.1:0\"\n",
        engine,
        Hooks { reloader: Some(reloader), ..Hooks::default() },
    )
    .await;
    let c = reqwest::Client::new();
    let get = |path: &str| c.get(s.admin(path)).send();

    assert_eq!(get("/healthz").await.unwrap().text().await.unwrap(), "ok");
    assert_eq!(get("/readyz").await.unwrap().status(), 200);
    assert_eq!(get("/metrics").await.unwrap().status(), 404, "no recorder in this test");
    assert_eq!(c.post(s.admin("/admin/rollback")).send().await.unwrap().status(), 409);

    let res = c.post(s.admin("/admin/reload")).send().await.unwrap();
    assert_eq!(res.text().await.unwrap(), r#"{"version":2}"#);
    let res = c.post(s.admin("/admin/reload")).send().await.unwrap();
    assert_eq!(res.status(), 400);
    let errors: serde_json::Value = serde_json::from_str(&res.text().await.unwrap()).unwrap();
    assert_eq!(errors["errors"].as_array().unwrap().len(), 2);

    let snap: serde_json::Value =
        serde_json::from_str(&get("/admin/snapshot").await.unwrap().text().await.unwrap()).unwrap();
    assert_eq!(snap["version"], 2);
    assert_eq!(snap["plans"], serde_json::json!(["p"]));
    assert_eq!(snap["history"], serde_json::json!([1]));
    assert_eq!(c.post(s.http("/p")).body("x").send().await.unwrap().text().await.unwrap(), "x-b");

    let res = c.post(s.admin("/admin/rollback")).send().await.unwrap();
    assert_eq!(res.text().await.unwrap(), r#"{"version":1}"#);
    assert_eq!(c.post(s.http("/p")).body("x").send().await.unwrap().text().await.unwrap(), "x-a");
    drop(c);
    s.stop().await;
}

#[tokio::test]
async fn the_admin_allowlist_refuses_other_addresses() {
    let engine = Arc::new(Engine::new(registry(), &plans(&[("p", "", 0, 1000)])).unwrap());
    let s = start(
        "[[http]]\naddr = \"127.0.0.1:0\"\nroutes = { \"/p\" = \"p\" }\n\
         [admin]\naddr = \"127.0.0.1:0\"\nallow = [\"10.0.0.0/8\"]\n",
        engine,
        Hooks::default(),
    )
    .await;
    let res = reqwest::get(s.admin("/healthz")).await.unwrap();
    assert_eq!(res.status(), 403);
    s.stop().await;
}

#[tokio::test]
async fn the_tcp_adapter_pipelines_in_order_and_maps_statuses() {
    let engine = Arc::new(Engine::new(registry(), &plans(&[("p", "!", 0, 1000)])).unwrap());
    let s =
        start("[[tcp]]\naddr = \"127.0.0.1:0\"\nplan = \"p\"\nmax_frame_bytes = 64\n", engine, Hooks::default()).await;
    let mut conn = tokio::net::TcpStream::connect(s.addrs.tcp.unwrap()).await.unwrap();

    // Three pipelined requests; the first is slowest, yet replies keep request order.
    send_frame(&mut conn, b"60|one").await;
    send_frame(&mut conn, b"10|two").await;
    send_frame(&mut conn, b"three").await;
    assert_eq!(read_frame(&mut conn).await.unwrap(), (0, Bytes::from("one!")));
    assert_eq!(read_frame(&mut conn).await.unwrap(), (0, Bytes::from("two!")));
    assert_eq!(read_frame(&mut conn).await.unwrap(), (0, Bytes::from("three!")));

    send_frame(&mut conn, b"bad").await;
    assert_eq!(read_frame(&mut conn).await.unwrap(), (1, Bytes::from("bad input")));

    // An oversize frame closes the connection.
    send_frame(&mut conn, &[b'x'; 100]).await;
    assert!(read_frame(&mut conn).await.is_none());
    drop(conn);
    s.stop().await;
}

#[tokio::test]
async fn shutdown_lets_in_flight_requests_finish_and_flips_readiness() {
    let engine = Arc::new(Engine::new(registry(), &plans(&[("p", "", 0, 5000)])).unwrap());
    let s = start(
        "[[http]]\naddr = \"127.0.0.1:0\"\nroutes = { \"/p\" = \"p\" }\n[admin]\naddr = \"127.0.0.1:0\"\n\
         [shutdown]\ndrain_timeout_ms = 3000\n",
        engine,
        Hooks::default(),
    )
    .await;
    let c = reqwest::Client::new();
    let slow = tokio::spawn({
        let (c, url) = (c.clone(), s.http("/p"));
        async move { c.post(url).body("300|late").send().await.unwrap().text().await.unwrap() }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    s.shutdown.cancel();
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(c.get(s.admin("/readyz")).send().await.unwrap().status(), 503, "not ready while draining");
    assert_eq!(slow.await.unwrap(), "late", "the in-flight request finished");
    drop(c);
    s.finish().await;
}

#[tokio::test]
async fn http_routes_accept_get_and_pass_the_query_string() {
    let engine = Arc::new(Engine::new(registry(), &plans(&[("p", "-a", 0, 1000)])).unwrap());
    let s = start("[[http]]\naddr = \"127.0.0.1:0\"\nroutes = { \"/p\" = \"p\" }\n", engine, Hooks::default()).await;
    let client = reqwest::Client::new();

    let res = client.get(s.http("/p?user=7&event=click")).send().await.unwrap();
    assert_eq!(res.status(), 200);
    assert_eq!(res.text().await.unwrap(), "user=7&event=click-a");

    let res = client.post(s.http("/p?ignored=1")).body("body").send().await.unwrap();
    assert_eq!(res.text().await.unwrap(), "body-a", "a POST body wins over the query");

    let res = client.put(s.http("/p")).body("x").send().await.unwrap();
    assert_eq!(res.status(), 405);
    drop(client);
    s.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn probes_answer_while_every_traffic_worker_is_blocked() {
    let engine = Arc::new(Engine::new(registry(), &plans(&[("p", "-a", 1, 1000)])).unwrap());
    let s = start(
        "[[http]]\naddr = \"127.0.0.1:0\"\nroutes = { \"/p\" = \"p\" }\n[admin]\naddr = \"127.0.0.1:0\"\n",
        engine,
        Hooks::default(),
    )
    .await;
    let (healthz, metrics) = (s.admin("/healthz"), s.admin("/readyz"));
    // Hold both of the runtime's worker threads, the ones that serve traffic,
    // with synchronous work, as an overloaded or misbehaving module would.
    let held = Instant::now();
    for _ in 0..2 {
        tokio::spawn(async { std::thread::sleep(Duration::from_millis(800)) });
    }
    std::thread::sleep(Duration::from_millis(50));
    // Ask from a thread of its own: this runtime can't run anything now.
    let took = std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async {
            let started = Instant::now();
            for url in [healthz, metrics] {
                let res = reqwest::get(&url).await.unwrap();
                assert_eq!(res.status(), 200, "{url}");
            }
            started.elapsed()
        })
    })
    .join()
    .unwrap();
    assert!(held.elapsed() < Duration::from_millis(800), "the workers were free again before the probes answered");
    assert!(took < Duration::from_millis(300), "probes took {took:?} while traffic workers were held");
    tokio::time::sleep(Duration::from_millis(800)).await;
    s.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_admin_server_describes_each_plan_and_follows_reloads() {
    let engine = Arc::new(Engine::new(registry(), &plans(&[("p", "-a", 1, 1000), ("q", "-q", 0, 500)])).unwrap());
    let reloader: Reloader = {
        let engine = engine.clone();
        Arc::new(move || engine.reload(&plans(&[("p", "-b", 2, 900)])).map_err(|d| d.to_string()))
    };
    let s = start(
        "[[http]]\naddr = \"127.0.0.1:0\"\nroutes = { \"/p\" = \"p\" }\n[admin]\naddr = \"127.0.0.1:0\"\n",
        engine,
        Hooks { reloader: Some(reloader), ..Hooks::default() },
    )
    .await;
    let client = reqwest::Client::new();
    let get = |path: &str| {
        let (client, url) = (client.clone(), s.admin(path));
        async move {
            let res = client.get(url).send().await.unwrap();
            let status = res.status().as_u16();
            (status, serde_json::from_slice::<serde_json::Value>(&res.bytes().await.unwrap()).unwrap())
        }
    };

    let (status, list) = get("/admin/plans").await;
    assert_eq!(status, 200);
    assert_eq!(list["version"], 1);
    assert_eq!(list["plans"][0], serde_json::json!({ "name": "p", "nodes": 4, "time_budget_ms": 1000 }));
    assert_eq!(list["plans"][1]["name"], "q");

    let (status, p) = get("/admin/plans/p").await;
    assert_eq!(status, 200);
    assert_eq!((p["version"].as_u64(), p["name"].as_str(), p["root"].as_str()), (Some(1), Some("p"), Some("decode")));
    let work = p["nodes"].as_array().unwrap().iter().find(|n| n["name"] == "work").unwrap();
    assert_eq!(work["kind"], "module");
    assert!(work.get("config").is_none(), "config tables are hidden unless show_config is set");
    assert_eq!(p["edges"].as_array().unwrap().len(), 2);
    // A second request is served from the cache, with the same bytes.
    assert_eq!(get("/admin/plans/p").await.1, p);

    let (status, missing) = get("/admin/plans/nope").await;
    assert_eq!((status, missing["error"].as_str()), (404, Some("no plan `nope`")));

    // After a reload the descriptions come from the new snapshot.
    assert_eq!(client.post(s.admin("/admin/reload")).send().await.unwrap().status(), 200);
    let (_, list) = get("/admin/plans").await;
    assert_eq!((list["version"].as_u64(), list["plans"].as_array().unwrap().len()), (Some(2), 1));
    let (_, p) = get("/admin/plans/p").await;
    assert_eq!((p["version"].as_u64(), p["time_budget_ms"].as_u64()), (Some(2), Some(900)));
    assert_eq!(get("/admin/plans/q").await.0, 404);
    // The client's connection pool keeps a task of its own while it lives.
    drop(client);
    s.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn show_config_puts_node_config_tables_in_the_description() {
    let engine = Arc::new(Engine::new(registry(), &plans(&[("p", "-a", 1, 1000)])).unwrap());
    let s = start(
        "[[http]]\naddr = \"127.0.0.1:0\"\nroutes = { \"/p\" = \"p\" }\n\
         [admin]\naddr = \"127.0.0.1:0\"\nshow_config = true\n",
        engine,
        Hooks::default(),
    )
    .await;
    let body = reqwest::get(s.admin("/admin/plans/p")).await.unwrap().bytes().await.unwrap();
    let p: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let work = p["nodes"].as_array().unwrap().iter().find(|n| n["name"] == "work").unwrap();
    assert_eq!(work["config"], serde_json::json!({ "suffix": "-a", "delay_ms": 1 }));
    s.stop().await;
}

async fn get_text(url: &str) -> (u16, reqwest::header::HeaderMap, String) {
    let res = reqwest::get(url).await.unwrap();
    let (status, headers) = (res.status().as_u16(), res.headers().clone());
    (status, headers, res.text().await.unwrap())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_graph_page_draws_the_plan_and_reports_live_numbers() {
    let engine = Arc::new(Engine::new(registry(), &plans(&[("graphed", "-g", 0, 1000)])).unwrap());
    let s = start(
        "[[http]]\naddr = \"127.0.0.1:0\"\nroutes = { \"/g\" = \"graphed\" }\n[admin]\naddr = \"127.0.0.1:0\"\n",
        engine,
        Hooks::default(),
    )
    .await;

    let (status, headers, html) = get_text(&s.admin("/admin/plans/graphed/graph")).await;
    assert_eq!(status, 200);
    assert_eq!(headers["content-type"], "text/html; charset=utf-8");
    assert_eq!(headers["x-frame-options"], "DENY");
    let csp = headers["content-security-policy"].to_str().unwrap();
    assert!(csp.contains("default-src 'none'") && csp.contains("script-src 'self'"), "{csp}");
    assert!(html.contains("<svg") && html.contains("data-node=\"work\""), "the drawing is in the page");
    assert!(html.contains(r#"<script type="application/json" id="plan">{"name":"graphed""#));
    assert!(html.contains(r#"<script src="../../assets/graph.js">"#));
    assert_eq!(get_text(&s.admin("/admin/plans/graphed/graph")).await.2, html, "served from the cache");
    let (status, headers, js) = get_text(&s.admin("/admin/assets/graph.js")).await;
    assert_eq!((status, headers["content-type"].to_str().unwrap()), (200, "text/javascript; charset=utf-8"));
    assert!(js.contains("fetch(\"stats\""));
    let (status, _, index) = get_text(&s.admin("/admin/")).await;
    assert_eq!(status, 200);
    assert!(index.contains(r#"<a href="plans/graphed/graph">graphed</a>"#), "{index}");
    assert_eq!(get_text(&s.admin("/admin/plans/nope/graph")).await.0, 404);

    let client = reqwest::Client::new();
    for _ in 0..3 {
        assert_eq!(client.post(s.http("/g")).body("x").send().await.unwrap().status(), 200);
    }
    let (status, _, body) = get_text(&s.admin("/admin/plans/graphed/stats")).await;
    assert_eq!(status, 200);
    let stats: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!((stats["plan"].as_str(), stats["version"].as_u64()), (Some("graphed"), Some(1)));
    assert_eq!(stats["requests"]["ok"], 3);
    assert_eq!(stats["duration"]["count"], 3);
    assert_eq!(stats["listeners"]["in_flight"], 0);
    let work = stats["nodes"].as_array().unwrap().iter().find(|n| n["name"] == "work").unwrap();
    assert_eq!((work["duration"]["count"].as_u64(), work["in_flight"].as_i64()), (Some(3), Some(0)));
    assert_eq!(work["duration"]["buckets"].as_array().unwrap().len(), 15);
    assert_eq!(get_text(&s.admin("/admin/plans/nope/stats")).await.0, 404);
    drop(client);
    s.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn admin_requests_beyond_four_wait_but_probes_never_do() {
    let engine = Arc::new(Engine::new(registry(), &plans(&[("p", "-a", 0, 1000)])).unwrap());
    let running = Arc::new(AtomicUsize::new(0));
    let most = Arc::new(AtomicUsize::new(0));
    let reloader: Reloader = {
        let (running, most) = (running.clone(), most.clone());
        Arc::new(move || {
            let now = running.fetch_add(1, Ordering::SeqCst) + 1;
            most.fetch_max(now, Ordering::SeqCst);
            std::thread::sleep(Duration::from_millis(150));
            running.fetch_sub(1, Ordering::SeqCst);
            Ok(1)
        })
    };
    let s = start(
        "[[http]]\naddr = \"127.0.0.1:0\"\nroutes = { \"/p\" = \"p\" }\n[admin]\naddr = \"127.0.0.1:0\"\n",
        engine,
        Hooks { reloader: Some(reloader), ..Hooks::default() },
    )
    .await;
    let client = reqwest::Client::new();
    let started = Instant::now();
    let reloads: Vec<_> = (0..8)
        .map(|_| {
            let (client, url) = (client.clone(), s.admin("/admin/reload"));
            tokio::spawn(async move { client.post(url).send().await.unwrap().status().as_u16() })
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let probe = Instant::now();
    assert_eq!(client.get(s.admin("/healthz")).send().await.unwrap().status(), 200);
    assert!(probe.elapsed() < Duration::from_millis(100), "the probe waited {:?}", probe.elapsed());
    for r in reloads {
        assert_eq!(r.await.unwrap(), 200);
    }
    assert_eq!(most.load(Ordering::SeqCst), 4, "at most four admin requests ran at once");
    assert!(started.elapsed() >= Duration::from_millis(300), "eight requests took two rounds");
    drop(client);
    s.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_plan_too_large_to_draw_gets_its_description_only() {
    let mut text = String::from(
        "[plans.big]\nroot = \"decode\"\nterminal = \"error\"\ntime_budget_ms = 1000\nlinks = [\"decode -> w0\"",
    );
    for i in 0..499 {
        let next = if i == 498 { "encode".to_owned() } else { format!("w{}", i + 1) };
        text.push_str(&format!(", \"w{i} -> {next}\""));
    }
    text.push_str(
        "]\n[plans.big.nodes]\ndecode = { module = \"BodyDecoder\" }\nencode = { module = \"ReplyEncoder\" }\n",
    );
    text.push_str("error = { module = \"ErrorReply\" }\n");
    // One node engraves the reply; the rest pass the request on.
    for i in 0..498 {
        text.push_str(&format!("w{i} = {{ module = \"Mark\", config = {{ name = \"big\", delay_ms = 0 }} }}\n"));
    }
    text.push_str("w498 = { module = \"Work\", config = { suffix = \"\", delay_ms = 0 } }\n");
    let engine = Arc::new(Engine::new(registry(), &forkline_plan::PlansFile::from_toml_str(&text).unwrap()).unwrap());
    let s = start(
        "[[http]]\naddr = \"127.0.0.1:0\"\nroutes = { \"/b\" = \"big\" }\n[admin]\naddr = \"127.0.0.1:0\"\n",
        engine,
        Hooks::default(),
    )
    .await;
    let (status, _, body) = get_text(&s.admin("/admin/plans/big/graph")).await;
    assert_eq!(status, 422);
    assert!(body.contains("502 nodes"), "{body}");
    assert_eq!(get_text(&s.admin("/admin/plans/big")).await.0, 200);
    let (_, _, index) = get_text(&s.admin("/admin/")).await;
    assert!(index.contains("too large to draw"), "{index}");
    s.stop().await;
}
