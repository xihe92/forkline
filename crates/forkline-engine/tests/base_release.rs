//! A fork whose paths meet at a join saves the map as it was at the fork, for
//! its joins to merge against. The last of its joins to get a path takes the
//! saved map, so a value erased after the join is freed when it is erased,
//! not held until the request ends.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]

mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicIsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use forkline_core::{
    Build, BuildError, Ctx, Decode, Empty, Encode, Join, Module, NoConfig, NodeError, PlanError, Registry, Reply,
    Terminal,
};
use forkline_engine::{Engine, LoadInput, Request};
use forkline_macros::interface;
use forkline_plan::PlansFile;
use serde::Deserialize;

/// Copies of `Big` alive now.
static LIVE: AtomicIsize = AtomicIsize::new(0);

/// A large value that counts its live copies.
struct Big(#[allow(dead_code)] Vec<u8>);
impl Big {
    fn new() -> Self {
        LIVE.fetch_add(1, Ordering::SeqCst);
        Self(vec![0; 1 << 20])
    }
}
impl Clone for Big {
    fn clone(&self) -> Self {
        LIVE.fetch_add(1, Ordering::SeqCst);
        Self(self.0.clone())
    }
}
impl Drop for Big {
    fn drop(&mut self) {
        LIVE.fetch_sub(1, Ordering::SeqCst);
    }
}

interface! {
    #[forkline(crate = forkline_core)]
    pub struct SeedIo { tentative big: Big }
}
interface! {
    #[forkline(crate = forkline_core)]
    pub struct ClearIo { erased big: Big }
}
interface! {
    #[forkline(crate = forkline_core)]
    pub struct CheckIo { engraved live: i64 }
}
interface! {
    #[forkline(crate = forkline_core)]
    pub struct ReplyIo { read live: i64 }
}

struct Seed;
impl Build for Seed {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Decode for Seed {
    type Io<'a> = SeedIo<'a>;
    fn decode(&self, _: &Ctx, _: &Bytes, mut io: SeedIo<'_>) -> Result<(), NodeError> {
        io.set_big(Big::new());
        Ok(())
    }
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields, default)]
struct WaitConfig {
    delay_ms: u64,
}

/// Does nothing, after an optional delay.
struct Wait(u64);
impl Build for Wait {
    type Config = WaitConfig;
    fn build(c: WaitConfig) -> Result<Self, BuildError> {
        Ok(Self(c.delay_ms))
    }
}
impl Module for Wait {
    type Io<'a> = Empty<'a>;
    async fn call(&self, _: &Ctx, _: Empty<'_>) -> Result<(), NodeError> {
        tokio::time::sleep(Duration::from_millis(self.0)).await;
        Ok(())
    }
}

struct Merge;
impl Build for Merge {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Join for Merge {
    type Io<'a> = Empty<'a>;
    fn on_path(&self, _: &Ctx, _: &Empty<'_>, _: Empty<'_>) -> Result<(), NodeError> {
        Ok(())
    }
}

struct Clear;
impl Build for Clear {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Module for Clear {
    type Io<'a> = ClearIo<'a>;
    async fn call(&self, _: &Ctx, mut io: ClearIo<'_>) -> Result<(), NodeError> {
        io.unset_big();
        Ok(())
    }
}

/// Records how many copies of `Big` are alive when it runs.
struct Check;
impl Build for Check {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Module for Check {
    type Io<'a> = CheckIo<'a>;
    async fn call(&self, _: &Ctx, mut io: CheckIo<'_>) -> Result<(), NodeError> {
        io.set_live(i64::try_from(LIVE.load(Ordering::SeqCst)).unwrap());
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
impl Encode for Answer {
    type Io<'a> = ReplyIo<'a>;
    fn encode(&self, _: &Ctx, io: ReplyIo<'_>) -> Result<Reply, NodeError> {
        Ok(Reply::ok(format!("live={}", io.live())))
    }
}

struct Show;
impl Build for Show {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Terminal for Show {
    type Io<'a> = Empty<'a>;
    fn respond(&self, _: &Ctx, _: Empty<'_>, e: &PlanError) -> Result<Reply, NodeError> {
        Ok(Reply::error(e.kind, format!("{}: {}", e.node, e.message)))
    }
}

fn engine(plans: &str) -> Engine {
    let registry = Registry::builder()
        .decode::<Seed>("Seed")
        .module::<Wait>("Wait")
        .join::<Merge>("Merge")
        .module::<Clear>("Clear")
        .module::<Check>("Check")
        .encode::<Answer>("Answer")
        .terminal::<Show>("Show")
        .build()
        .unwrap();
    let plans = PlansFile::from_toml_str(plans).unwrap();
    Engine::builder(Arc::new(registry))
        .build(LoadInput { plans: &plans, services: Arc::default(), config_hash: 0 })
        .unwrap()
}

async fn run(engine: &Engine) -> Bytes {
    let reply = engine.call("p", Request::in_process(Bytes::new())).await.unwrap();
    support::assert_settled().await;
    assert_eq!(LIVE.load(Ordering::SeqCst), 0, "a copy of the value outlived the request");
    reply.body
}

const TAIL: &str = "clear = { module = \"Clear\" }\ncheck = { module = \"Check\" }\n\
                    encode = { module = \"Answer\" }\nerror = { module = \"Show\" }\n";

/// One test, so the live count isn't shared between tests running at once.
#[tokio::test]
async fn a_value_erased_after_the_join_is_freed_when_it_is_erased() {
    // One join: it takes the saved map when its first path arrives.
    let one = engine(&format!(
        "[plans.p]\nroot = \"decode\"\nterminal = \"error\"\n\
         links = [\"decode -> a\", \"decode -> b\", \"a -> merge\", \"b -> merge\",\n\
                  \"merge -> clear\", \"clear -> check\", \"check -> encode\"]\n\
         [plans.p.nodes]\ndecode = {{ module = \"Seed\" }}\n\
         a = {{ module = \"Wait\" }}\nb = {{ module = \"Wait\", config = {{ delay_ms = 5 }} }}\n\
         merge = {{ module = \"Merge\" }}\n{TAIL}"
    ));
    assert_eq!(run(&one).await, Bytes::from("live=0"));

    // Two joins owned by the fork: `c` goes round `j1` to `j2`. The saved
    // map must last until both have a path, whichever gets one first.
    for (ab, c) in [(0, 20), (20, 0)] {
        let two = engine(&format!(
            "[plans.p]\nroot = \"decode\"\nterminal = \"error\"\n\
             links = [\"decode -> a\", \"decode -> b\", \"decode -> c\", \"a -> j1\", \"b -> j1\",\n\
                      \"j1 -> j2\", \"c -> j2\", \"j2 -> clear\", \"clear -> check\", \"check -> encode\"]\n\
             [plans.p.nodes]\ndecode = {{ module = \"Seed\" }}\n\
             a = {{ module = \"Wait\", config = {{ delay_ms = {ab} }} }}\n\
             b = {{ module = \"Wait\", config = {{ delay_ms = {ab} }} }}\n\
             c = {{ module = \"Wait\", config = {{ delay_ms = {c} }} }}\n\
             j1 = {{ module = \"Merge\" }}\nj2 = {{ module = \"Merge\" }}\n{TAIL}"
        ));
        assert_eq!(run(&two).await, Bytes::from("live=0"), "a and b wait {ab} ms, c waits {c} ms");
    }
}
