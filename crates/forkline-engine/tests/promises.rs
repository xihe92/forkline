//! What the plan checks promise, checked at runtime: a node that declares a
//! key `in` finds it whenever it runs. Each test is a way module code could
//! once break that promise in a plan the checks accept; now the engine keeps
//! it, or fails the module that broke its own contract.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use forkline_core::{
    Build, BuildError, Ctx, Decode, Empty, Encode, Join, JoinStep, Module, NoConfig, NodeError, PlanError, Registry,
    Reply, Status, Terminal,
};
use forkline_engine::{Engine, Request};
use forkline_macros::interface;
use forkline_plan::PlansFile;
use serde::Deserialize;

/// What `in price` readers saw: (node, present).
static SEEN: Mutex<Vec<(String, bool)>> = Mutex::new(Vec::new());
/// One request at a time, since they share `SEEN`.
static ONE_AT_A_TIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn saw(node: &str, present: bool) {
    SEEN.lock().unwrap().push((node.to_owned(), present));
}

macro_rules! unit {
    ($name:ident) => {
        struct $name;
        impl Build for $name {
            type Config = NoConfig;
            fn build(_: NoConfig) -> Result<Self, BuildError> {
                Ok(Self)
            }
        }
    };
}

interface! {
    #[forkline(crate = forkline_core)]
    pub struct PriceOut { out price: i64 }
}
interface! {
    #[forkline(crate = forkline_core)]
    pub struct PriceIn { in price: i64 }
}

unit!(Dec);
impl Decode for Dec {
    type Io<'a> = Empty<'a>;
    fn decode(&self, _: &Ctx, _: &Bytes, _: Empty<'_>) -> Result<(), NodeError> {
        Ok(())
    }
}

unit!(Noop);
impl Module for Noop {
    type Io<'a> = Empty<'a>;
    async fn call(&self, _: &Ctx, _: Empty<'_>) -> Result<(), NodeError> {
        Ok(())
    }
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields, default)]
struct PriceConfig {
    delay_ms: u64,
    fail: bool,
    /// Declares `out price` but doesn't write it.
    skip: bool,
}

/// Writes `price = 7`, after a delay, unless told to fail or skip.
struct Price(PriceConfig);
impl Build for Price {
    type Config = PriceConfig;
    fn build(c: PriceConfig) -> Result<Self, BuildError> {
        Ok(Self(c))
    }
}
impl Module for Price {
    type Io<'a> = PriceOut<'a>;
    async fn call(&self, _: &Ctx, mut io: PriceOut<'_>) -> Result<(), NodeError> {
        tokio::time::sleep(Duration::from_millis(self.0.delay_ms)).await;
        if self.0.fail {
            return Err(NodeError::msg("pricing failed"));
        }
        if !self.0.skip {
            io.set_price(7);
        }
        Ok(())
    }
}

#[derive(Deserialize)]
struct NameConfig {
    name: String,
}

/// Reads `in price` and records whether it was there.
struct Reader(String);
impl Build for Reader {
    type Config = NameConfig;
    fn build(c: NameConfig) -> Result<Self, BuildError> {
        Ok(Self(c.name))
    }
}
impl Module for Reader {
    type Io<'a> = PriceIn<'a>;
    async fn call(&self, _: &Ctx, io: PriceIn<'_>) -> Result<(), NodeError> {
        saw(&self.0, io.price().is_some());
        Ok(())
    }
}

// Merges without touching keys.
unit!(J);
impl Join for J {
    type Io<'a> = Empty<'a>;
    fn on_path(&self, _: &Ctx, _: &Empty<'_>, _: Empty<'_>) -> Result<JoinStep, NodeError> {
        Ok(JoinStep::Wait)
    }
}

// Continues on the first path, without saying it may.
unit!(FirstWins);
impl Join for FirstWins {
    type Io<'a> = Empty<'a>;
    fn on_path(&self, _: &Ctx, _: &Empty<'_>, _: Empty<'_>) -> Result<JoinStep, NodeError> {
        Ok(JoinStep::Done)
    }
}

// Declares `out price` but never writes it.
unit!(LazyJoin);
impl Join for LazyJoin {
    type Io<'a> = PriceOut<'a>;
    fn on_path(&self, _: &Ctx, _: &PriceOut<'_>, _: PriceOut<'_>) -> Result<JoinStep, NodeError> {
        Ok(JoinStep::Wait)
    }
}

// First answer wins, declared.
unit!(Early);
impl Join for Early {
    type Io<'a> = Empty<'a>;
    const DONE_EARLY: bool = true;
    fn on_path(&self, _: &Ctx, _: &Empty<'_>, _: Empty<'_>) -> Result<JoinStep, NodeError> {
        Ok(JoinStep::Done)
    }
}

interface! {
    #[forkline(crate = forkline_core)]
    pub struct PriceOpt { opt price: i64 }
}

// Replies with `price`, which may be absent.
unit!(EncMaybePrice);
impl Encode for EncMaybePrice {
    type Io<'a> = PriceOpt<'a>;
    fn encode(&self, _: &Ctx, io: PriceOpt<'_>) -> Result<Reply, NodeError> {
        Ok(Reply::ok(io.price().map_or_else(|| "no price".to_owned(), |p| format!("price={p}"))))
    }
}

// Declares `in price` and records what both views hold on each call.
unit!(ReadingJoin);
impl Join for ReadingJoin {
    type Io<'a> = PriceIn<'a>;
    fn on_path(&self, _: &Ctx, path: &PriceIn<'_>, merged: PriceIn<'_>) -> Result<JoinStep, NodeError> {
        saw("join path view", path.price().is_some());
        saw("join merged view", merged.price().is_some());
        Ok(JoinStep::Wait)
    }
}

unit!(EncPrice);
impl Encode for EncPrice {
    type Io<'a> = PriceIn<'a>;
    fn encode(&self, _: &Ctx, io: PriceIn<'_>) -> Result<Reply, NodeError> {
        Ok(Reply::ok(io.price().map_or_else(|| "price missing".to_owned(), |p| format!("price={p}"))))
    }
}

// Replies without reading anything.
unit!(EncNothing);
impl Encode for EncNothing {
    type Io<'a> = Empty<'a>;
    fn encode(&self, _: &Ctx, _: Empty<'_>) -> Result<Reply, NodeError> {
        Ok(Reply::ok("done"))
    }
}

unit!(Err0);
impl Terminal for Err0 {
    type Io<'a> = Empty<'a>;
    fn respond(&self, _: &Ctx, _: Empty<'_>, e: &PlanError) -> Result<Reply, NodeError> {
        Ok(Reply::error(e.kind, e.to_string()))
    }
}

fn registry() -> Arc<Registry> {
    Arc::new(
        Registry::builder()
            .decode::<Dec>("Dec")
            .module::<Noop>("Noop")
            .module::<Price>("Price")
            .module::<Reader>("Reader")
            .join::<J>("J")
            .join::<FirstWins>("FirstWins")
            .join::<ReadingJoin>("ReadingJoin")
            .join::<Early>("Early")
            .join::<LazyJoin>("LazyJoin")
            .encode::<EncPrice>("EncPrice")
            .encode::<EncMaybePrice>("EncMaybePrice")
            .encode::<EncNothing>("EncNothing")
            .terminal::<Err0>("Err")
            .build()
            .unwrap(),
    )
}

/// Runs one request through a plan the checks accept; returns the reply and
/// what the `in price` readers saw, detached paths included.
async fn run(on_conflict: &str, links: &str, nodes: &str) -> (Status, String, Vec<(String, bool)>) {
    let text = format!(
        "[plans.p]\nroot = \"decode\"\nterminal = \"error\"\non_conflict = \"{on_conflict}\"\nlinks = [{links}]\n\
         [plans.p.nodes]\ndecode = {{ module = \"Dec\" }}\nerror = {{ module = \"Err\" }}\n{nodes}\n"
    );
    let engine = match Engine::new(registry(), &PlansFile::from_toml_str(&text).unwrap()) {
        Ok(e) => e,
        Err(d) => panic!("the checks reject the plan: {d}"),
    };
    let _one = ONE_AT_A_TIME.lock().await;
    SEEN.lock().unwrap().clear();
    let reply = engine.call("p", Request::in_process("")).await.unwrap();
    engine.wait_detached().await;
    let seen = std::mem::take(&mut *SEEN.lock().unwrap());
    (reply.status, String::from_utf8_lossy(&reply.body).into_owned(), seen)
}

fn all_present(seen: &[(String, bool)]) -> bool {
    seen.iter().all(|(_, present)| *present)
}

fn checks_reject(links: &str, nodes: &str) -> String {
    let text = format!(
        "[plans.p]\nroot = \"decode\"\nterminal = \"error\"\nlinks = [{links}]\n\
         [plans.p.nodes]\ndecode = {{ module = \"Dec\" }}\nerror = {{ module = \"Err\" }}\n{nodes}\n"
    );
    match Engine::new(registry(), &PlansFile::from_toml_str(&text).unwrap()) {
        Ok(_) => panic!("the checks accept the plan"),
        Err(d) => d.to_string(),
    }
}

// A join may only continue early if its type says so: then the checks know
// a path may never arrive.
#[tokio::test(start_paused = true)]
async fn a_join_that_returns_done_without_saying_so_fails() {
    let links = r#""decode -> a", "decode -> b", "a -> j", "b -> j", "j -> encode""#;
    let nodes = "a = { module = \"Price\", config = { delay_ms = 50 } }\nb = { module = \"Noop\" }\n\
                 j = { module = \"FirstWins\" }\nencode = { module = \"EncPrice\" }";
    let (status, body, _) = run("error", links, nodes).await;
    assert!(matches!(status, Status::Error(_)), "{status:?} {body}");
    assert!(body.contains("DONE_EARLY"), "{body}");
}

#[tokio::test(start_paused = true)]
async fn after_a_join_that_may_be_done_early_a_key_one_path_writes_is_not_promised() {
    let links = r#""decode -> a", "decode -> b", "a -> j", "b -> j", "j -> encode""#;
    let price = "a = { module = \"Price\", config = { delay_ms = 50 } }\nb = { module = \"Noop\" }\n\
                 j = { module = \"Early\" }";
    let e = checks_reject(links, &format!("{price}\nencode = {{ module = \"EncPrice\" }}"));
    assert!(e.contains("node `encode`: reads `price`"), "{e}");
    // Read as `opt`, it runs, and the faster path wins.
    let (status, body, _) = run("error", links, &format!("{price}\nencode = {{ module = \"EncMaybePrice\" }}")).await;
    assert_eq!((status, body.as_str()), (Status::Ok, "no price"));
}

// The checks look at what `on_path` sees, before the merge.
#[test]
fn a_joins_own_reads_are_checked_before_the_merge() {
    let e = checks_reject(
        r#""decode -> a", "decode -> b", "a -> j", "b -> j", "j -> encode""#,
        "a = { module = \"Price\" }\nb = { module = \"Noop\" }\nj = { module = \"ReadingJoin\" }\n\
         encode = { module = \"EncPrice\" }",
    );
    assert!(e.contains("node `j`: reads `price`"), "{e}");
}

#[tokio::test(start_paused = true)]
async fn a_join_reading_a_key_written_before_the_fork_sees_it_in_both_views() {
    let links = r#""decode -> a", "a -> b", "a -> c", "b -> j", "c -> j", "j -> encode""#;
    let nodes = "a = { module = \"Price\" }\nb = { module = \"Noop\" }\nc = { module = \"Noop\" }\n\
                 j = { module = \"ReadingJoin\" }\nencode = { module = \"EncPrice\" }";
    let (status, body, seen) = run("error", links, nodes).await;
    assert_eq!((status, body.as_str()), (Status::Ok, "price=7"));
    assert_eq!(seen.len(), 4, "{seen:?}");
    assert!(all_present(&seen), "{seen:?}");
}

// A failure on a detached path stops the joins it could reach: they don't
// run without it, and neither does anything after them.
#[tokio::test(start_paused = true)]
async fn a_failed_detached_path_stops_the_joins_it_could_reach() {
    let links = r#""decode -> encode", "decode -> f", "f -> a", "f -> b", "f -> other", "a -> j", "b -> j",
                   "j -> r""#;
    let nodes = "encode = { module = \"EncNothing\" }\nf = { module = \"Noop\" }\n\
                 a = { module = \"Price\", config = { fail = true } }\nb = { module = \"Price\" }\n\
                 other = { module = \"Reader\", config = { name = \"other\" } }\n\
                 j = { module = \"J\" }\nr = { module = \"Reader\", config = { name = \"r\" } }";
    let links = links.replace("\"f -> other\"", "\"b -> other\"");
    let (status, body, seen) = run("error", &links, nodes).await;
    assert_eq!((status, body.as_str()), (Status::Ok, "done"));
    // `other`, after `b` and not after the failure, still runs; `r` doesn't.
    assert_eq!(seen, [("other".to_owned(), true)]);
}

#[tokio::test(start_paused = true)]
async fn a_failure_on_the_way_to_the_reply_fails_the_request() {
    let links = r#""decode -> a", "decode -> b", "a -> j", "b -> j", "j -> encode""#;
    let nodes = "a = { module = \"Price\", config = { fail = true } }\nb = { module = \"Noop\" }\n\
                 j = { module = \"J\" }\nencode = { module = \"EncPrice\" }";
    let (status, _, seen) = run("error", links, nodes).await;
    assert!(matches!(status, Status::Error(_)), "{status:?}");
    assert!(all_present(&seen));
}

// `out` is a promise: a module that returns without keeping it fails.
#[tokio::test(start_paused = true)]
async fn a_module_that_declares_out_but_does_not_write_fails() {
    let links = r#""decode -> a", "a -> encode""#;
    let nodes = "a = { module = \"Price\", config = { skip = true } }\nencode = { module = \"EncPrice\" }";
    let (status, body, _) = run("error", links, nodes).await;
    assert!(matches!(status, Status::Error(_)), "{status:?} {body}");
    assert!(body.contains("declares `out price` but returned without it"), "{body}");
}

// `Done` cancels the paths on their way to the join, and only those: a path
// that also leads elsewhere goes on, and so does what it brings there.
#[tokio::test(start_paused = true)]
async fn a_done_join_leaves_paths_that_also_lead_elsewhere_running() {
    // `a` writes `price` and forks to `e` (on to the early join `first`) and
    // `f` (on to `j`, before the reply). `b` reaches `first` well before `a`
    // is done.
    let links = r#""decode -> a", "decode -> b", "decode -> c", "a -> e", "a -> f", "e -> first", "b -> first",
                   "first -> leaf", "f -> j", "c -> j", "j -> encode""#;
    let nodes = "a = { module = \"Price\", config = { delay_ms = 50 } }\nb = { module = \"Noop\" }\n\
                 c = { module = \"Noop\" }\ne = { module = \"Noop\" }\nf = { module = \"Noop\" }\n\
                 first = { module = \"Early\" }\nleaf = { module = \"Noop\" }\nj = { module = \"J\" }\n\
                 encode = { module = \"EncPrice\" }";
    let (status, body, _) = run("error", links, nodes).await;
    assert_eq!((status, body.as_str()), (Status::Ok, "price=7"));
}

#[tokio::test(start_paused = true)]
async fn a_join_that_declares_out_but_does_not_write_fails() {
    let links = r#""decode -> a", "decode -> b", "a -> j", "b -> j", "j -> encode""#;
    let nodes = "a = { module = \"Noop\" }\nb = { module = \"Noop\" }\nj = { module = \"LazyJoin\" }\n\
                 encode = { module = \"EncPrice\" }";
    let (status, body, _) = run("error", links, nodes).await;
    assert!(matches!(status, Status::Error(_)), "{status:?} {body}");
    assert!(body.contains("declares `out price` but returned without it"), "{body}");
}
