//! Called plans: `call` and `for_each` nodes, and `Engine::call_with`.
//!
//! The guarantees tested here, each against a deliberate break of the
//! engine: `for_each` returns results in input order whatever order its runs
//! finish in; no more than `concurrency` runs are live at once; cancelling
//! the caller ends every run; `on_error = "collect"` lists exactly the
//! elements that failed; an element reaches its run by pointer.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use forkline_core::{
    Build, BuildError, Ctx, Decode, ElementFailure, Encode, ErrorKind, Module, NoConfig, NodeError, PlanError,
    Registry, Reply, ServiceRegistry, Status, Terminal,
};
use forkline_engine::{Engine, EngineError, Request};
use forkline_macros::interface;
use forkline_plan::PlansFile;
use proptest::prelude::*;

/// How many runs of `Price` are live, the most there ever were, and how many
/// started and ended (returned or were dropped).
#[derive(Default)]
struct Counters {
    live: AtomicUsize,
    max: AtomicUsize,
    started: AtomicUsize,
    ended: AtomicUsize,
}

/// Counts a run as live until it is dropped, however it ends.
struct Live(Arc<Counters>);

impl Live {
    fn start(c: &Arc<Counters>) -> Self {
        let now = c.live.fetch_add(1, Ordering::SeqCst) + 1;
        c.max.fetch_max(now, Ordering::SeqCst);
        c.started.fetch_add(1, Ordering::SeqCst);
        Self(c.clone())
    }
}

impl Drop for Live {
    fn drop(&mut self) {
        self.0.live.fetch_sub(1, Ordering::SeqCst);
        self.0.ended.fetch_add(1, Ordering::SeqCst);
    }
}

interface! {
    #[forkline(crate = forkline_core)]
    pub struct PriceIo { read item: String, read tier: u32, engraved line: String }
}

/// `item` is `name` or `name:delay_ms`; `fail` fails, `panic` panics.
struct Price;
impl Build for Price {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Module for Price {
    type Io<'a> = PriceIo<'a>;
    async fn call(&self, cx: &Ctx, mut io: PriceIo<'_>) -> Result<(), NodeError> {
        let counters = cx.service::<Arc<Counters>>("counters")?;
        let _live = Live::start(&counters);
        let item = io.item().clone();
        let (name, delay) = item.split_once(':').map_or((item.as_str(), 0), |(n, d)| (n, d.parse().unwrap()));
        tokio::time::sleep(Duration::from_millis(delay)).await;
        match name {
            "fail" => return Err(NodeError::new(ErrorKind::Module, "no price")),
            "panic" => panic!("priced a panic"),
            _ => {}
        }
        let line = format!("{name}x{}", io.tier());
        io.set_line(line);
        Ok(())
    }
}

interface! {
    #[forkline(crate = forkline_core)]
    pub struct OrderIo { engraved items: Vec<String>, engraved tier: u32 }
}

/// Body `tier;a,b,c`.
struct Dec;
impl Build for Dec {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Decode for Dec {
    type Io<'a> = OrderIo<'a>;
    fn decode(&self, _: &Ctx, body: &Bytes, mut io: OrderIo<'_>) -> Result<(), NodeError> {
        let text = String::from_utf8_lossy(body);
        let (tier, items) = text.split_once(';').unwrap();
        io.set_tier(tier.parse().unwrap());
        io.set_items(if items.is_empty() { Vec::new() } else { items.split(',').map(str::to_owned).collect() });
        Ok(())
    }
}

interface! {
    #[forkline(crate = forkline_core)]
    pub struct LinesIo { read lines: Vec<String>, read bad: Option<Vec<ElementFailure>> }
}

/// `a,b,c`, then `|0:module,2:panic` for the failed elements, if any.
struct Enc;
impl Build for Enc {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Encode for Enc {
    type Io<'a> = LinesIo<'a>;
    fn encode(&self, _: &Ctx, io: LinesIo<'_>) -> Result<Reply, NodeError> {
        let mut text = io.lines().join(",");
        if let Some(bad) = io.bad() {
            let bad: Vec<String> = bad.iter().map(|f| format!("{}:{}", f.index, f.kind)).collect();
            text = format!("{text}|{}", bad.join(","));
        }
        Ok(Reply::ok(text))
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
        Ok(Reply::error(e.kind, format!("{}: {}", e.node, e.message)))
    }
}

fn registry() -> Arc<Registry> {
    Arc::new(
        Registry::builder()
            .decode::<Dec>("Dec")
            .module::<Price>("Price")
            .module::<Pointer>("Pointer")
            .encode::<Enc>("Enc")
            .terminal::<Answer>("Err")
            .build()
            .unwrap(),
    )
}

const PLANS: &str = r#"
[plans.price_item]
inputs = ["item", "tier"]
outputs = ["line"]
root = "price"
[plans.price_item.nodes]
price = { module = "Price" }

[plans.cart]
inputs = ["items", "tier"]
outputs = ["lines"]
root = "each"
[plans.cart.nodes]
each = { for_each = "items", as = "item", plan = "price_item", inputs = { tier = "tier" },
         outputs = { line = "lines" }, concurrency = CONCURRENCY }

[plans.cart_collect]
inputs = ["items", "tier"]
outputs = ["lines", "bad"]
root = "each"
[plans.cart_collect.nodes]
each = { for_each = "items", as = "item", plan = "price_item", inputs = { tier = "tier" },
         outputs = { line = "lines" }, concurrency = CONCURRENCY, on_error = "collect", failed = "bad" }

[plans.cart_spawned]
inputs = ["items", "tier"]
outputs = ["lines"]
root = "each"
[plans.cart_spawned.nodes]
each = { for_each = "items", as = "item", plan = "price_item", inputs = { tier = "tier" },
         outputs = { line = "lines" }, concurrency = CONCURRENCY, spawn = true }

[plans.quote]
root = "decode"
terminal = "error"
time_budget_ms = BUDGET
links = ["decode -> price", "price -> encode"]
[plans.quote.nodes]
decode = { module = "Dec" }
price  = { call = "cart", inputs = { items = "items", tier = "tier" }, outputs = { lines = "lines" } }
encode = { module = "Enc" }
error  = { module = "Err" }

[plans.quote_collect]
root = "decode"
terminal = "error"
time_budget_ms = BUDGET
links = ["decode -> price", "price -> encode"]
[plans.quote_collect.nodes]
decode = { module = "Dec" }
price  = { call = "cart_collect", inputs = { items = "items", tier = "tier" },
           outputs = { lines = "lines", bad = "bad" } }
encode = { module = "Enc" }
error  = { module = "Err" }

[plans.pointers]
inputs = ["payloads"]
outputs = ["seen"]
root = "each"
[plans.pointers.nodes]
each = { for_each = "payloads", as = "payload", plan = "pointer", outputs = { address = "seen" } }

[plans.pointer]
inputs = ["payload"]
outputs = ["address"]
root = "look"
[plans.pointer.nodes]
look = { module = "Pointer" }
"#;

interface! {
    #[forkline(crate = forkline_core)]
    pub struct PointerIo { read payload: Arc<Vec<u8>>, engraved address: usize }
}

/// The address of the payload its run got.
struct Pointer;
impl Build for Pointer {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Module for Pointer {
    type Io<'a> = PointerIo<'a>;
    async fn call(&self, _: &Ctx, mut io: PointerIo<'_>) -> Result<(), NodeError> {
        let address = Arc::as_ptr(io.payload()) as usize;
        io.set_address(address);
        Ok(())
    }
}

fn engine(concurrency: usize, budget_ms: u64) -> (Engine, Arc<Counters>) {
    let counters = Arc::new(Counters::default());
    let services = ServiceRegistry::new().with("counters", counters.clone());
    let text = PLANS.replace("CONCURRENCY", &concurrency.to_string()).replace("BUDGET", &budget_ms.to_string());
    let engine = Engine::with_services(registry(), &PlansFile::from_toml_str(&text).unwrap(), Arc::new(services))
        .unwrap_or_else(|d| panic!("{d}"));
    (engine, counters)
}

async fn quote(engine: &Engine, plan: &str, body: &str) -> (Status, String) {
    let reply = engine.call(plan, Request::in_process(body.to_owned())).await.unwrap();
    (reply.status, String::from_utf8_lossy(&reply.body).into_owned())
}

#[tokio::test(start_paused = true)]
async fn a_call_runs_a_for_each_and_hands_the_lines_back() {
    let (engine, _) = engine(2, 1000);
    assert_eq!(quote(&engine, "quote", "2;tea,cake,jam").await, (Status::Ok, "teax2,cakex2,jamx2".into()));
    assert_eq!(quote(&engine, "quote", "3;").await, (Status::Ok, String::new()), "an empty list runs nothing");
}

#[tokio::test(start_paused = true)]
async fn results_keep_input_order_whatever_order_runs_finish_in() {
    let (engine, counters) = engine(3, 1000);
    // c finishes first and a last.
    let (status, text) = quote(&engine, "quote", "1;a:30,b:20,c:10").await;
    assert_eq!((status, text.as_str()), (Status::Ok, "ax1,bx1,cx1"));
    assert_eq!(counters.max.load(Ordering::SeqCst), 3, "the three ran at once");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn spawned_runs_go_on_the_worker_threads_and_keep_input_order() {
    let (engine, counters) = engine(3, 5000);
    let items: Vec<String> = (0..9).map(|i| format!("i{i}:{}", 30 - i * 3)).collect();
    let lines = vec![(String::from("items"), Arc::new(items) as forkline_core::Value), ("tier".into(), Arc::new(2u32))];
    let out = engine.call_with("cart_spawned", lines).await.unwrap();
    let got = out["lines"].downcast_ref::<Vec<String>>().unwrap();
    let want: Vec<String> = (0..9).map(|i| format!("i{i}x2")).collect();
    assert_eq!(*got, want);
    assert_eq!(counters.max.load(Ordering::SeqCst), 3);
    // A failed spawned run fails the node, as an inline one does.
    let lines = vec![
        (String::from("items"), Arc::new(vec![String::from("a"), "fail".into()]) as forkline_core::Value),
        ("tier".into(), Arc::new(2u32)),
    ];
    let err = engine.call_with("cart_spawned", lines).await.unwrap_err();
    assert!(err.to_string().contains("element 1: `price_item` node `price`: no price"), "{err}");
}

#[tokio::test(start_paused = true)]
async fn a_failed_run_fails_the_node_naming_the_called_plan_and_node() {
    let (engine, counters) = engine(1, 1000);
    let (status, text) = quote(&engine, "quote", "1;a,fail,c").await;
    assert_eq!(status, Status::Error(ErrorKind::Module));
    // The failure goes up two levels: price_item's node fails cart's
    // for_each node, which fails quote's call node.
    assert_eq!(text, "price: `cart` node `each`: element 1: `price_item` node `price`: no price");
    assert_eq!(counters.started.load(Ordering::SeqCst), 2, "with on_error = fail, c never started");

    let (status, text) = quote(&engine, "quote", "1;panic").await;
    assert_eq!(status, Status::Error(ErrorKind::Panic), "{text}");
}

#[tokio::test(start_paused = true)]
async fn collect_lists_exactly_the_failed_elements() {
    let (engine, _) = engine(2, 1000);
    let (status, text) = quote(&engine, "quote_collect", "5;fail,a,panic:5,b,fail:1").await;
    assert_eq!((status, text.as_str()), (Status::Ok, "ax5,bx5|0:module,2:panic,4:module"));
}

#[tokio::test(start_paused = true)]
async fn cancelling_the_caller_ends_every_run() {
    let (engine, counters) = engine(4, 50);
    let (status, _) = quote(&engine, "quote", "1;a:1000,b:1000,c:1000,d:1000,e:1000").await;
    assert_eq!(status, Status::Error(ErrorKind::Deadline));
    assert_eq!(counters.started.load(Ordering::SeqCst), 4);
    assert_eq!(counters.ended.load(Ordering::SeqCst), 4, "every run that started was dropped");
    assert_eq!(counters.live.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn an_element_reaches_its_run_by_pointer() {
    let (engine, _) = engine(1, 1000);
    let payloads: Vec<Arc<Vec<u8>>> = (0..3).map(|i| Arc::new(vec![i; 1024])).collect();
    let addresses: Vec<usize> = payloads.iter().map(|p| Arc::as_ptr(p) as usize).collect();
    let out = engine.call_with("pointers", vec![("payloads".into(), Arc::new(payloads))]).await.unwrap();
    let seen = out["seen"].downcast_ref::<Vec<usize>>().unwrap();
    assert_eq!(*seen, addresses, "each run saw the caller's payload, not a copy");
}

#[tokio::test]
async fn call_with_checks_the_inputs_and_engine_call_refuses_called_plans() {
    let (engine, _) = engine(1, 1000);
    let err = engine.call("cart", Request::in_process("x")).await.unwrap_err();
    assert!(matches!(err, EngineError::CalledPlan(ref p) if p == "cart"), "{err}");
    let err = engine.call_with("quote", Vec::new()).await.unwrap_err();
    assert!(matches!(err, EngineError::ServedPlan(_)), "{err}");
    let err = engine.call_with("price_item", vec![("item".into(), Arc::new(7u32))]).await.unwrap_err();
    assert_eq!(err.to_string(), "plan `price_item`: input `item` is a `alloc::string::String`");
    let err = engine.call_with("price_item", vec![("item".into(), Arc::new(String::from("tea")))]).await.unwrap_err();
    assert_eq!(err.to_string(), "plan `price_item`: input `tier` is missing");
    let out = engine
        .call_with("price_item", vec![("item".into(), Arc::new(String::from("tea"))), ("tier".into(), Arc::new(4u32))])
        .await
        .unwrap();
    assert_eq!(out["line"].downcast_ref::<String>().map(String::as_str), Some("teax4"));
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 64, ..ProptestConfig::default() })]

    /// Random delays and concurrency: the lines come back in input order,
    /// and no more runs than `concurrency` are ever live.
    #[test]
    fn order_and_concurrency_hold_for_random_delays(
        delays in proptest::collection::vec(0u64..40, 0..12),
        concurrency in 1usize..5,
    ) {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().start_paused(true).build().unwrap();
        runtime.block_on(async {
            let (engine, counters) = engine(concurrency, 100_000);
            let items: Vec<String> = delays.iter().enumerate().map(|(i, d)| format!("i{i}:{d}")).collect();
            let (status, text) = quote(&engine, "quote", &format!("1;{}", items.join(","))).await;
            let want: Vec<String> = (0..delays.len()).map(|i| format!("i{i}x1")).collect();
            prop_assert_eq!(status, Status::Ok);
            prop_assert_eq!(text, want.join(","));
            prop_assert!(counters.max.load(Ordering::SeqCst) <= concurrency);
            // When the first runs all wait, that many are live at once; a run
            // that doesn't wait ends in its first poll, before the next starts.
            if delays.len() >= concurrency && delays[..concurrency].iter().all(|&d| d > 0) {
                prop_assert_eq!(counters.max.load(Ordering::SeqCst), concurrency, "runs went at once");
            }
            Ok(())
        })?;
    }
}
