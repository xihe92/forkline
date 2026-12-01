//! What a join after a branch costs when the chosen arm changes a large
//! value in place: with the join, the base kept for it is a second holder of
//! the value, so the arm's first change copies it; without one, the arm's
//! map is the only holder and the change is made in place.
//!
//! `cargo bench -p forkline-engine --bench branch`
#![allow(missing_docs, unreachable_pub, clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::hint::black_box;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use common::{Fail, Pass};
use forkline_core::{Build, BuildError, Ctx, Decode, Encode, Module, NoConfig, NodeError, Registry, Reply};
use forkline_engine::{Engine, Request};
use forkline_macros::interface;
use forkline_plan::PlansFile;
use serde::Deserialize;

interface! {
    #[forkline(crate = forkline_core)]
    pub struct SeedIo { tentative big: Vec<u8> }
}
interface! {
    #[forkline(crate = forkline_core)]
    pub struct GrowIo { tentative big: Vec<u8> }
}
interface! {
    #[forkline(crate = forkline_core)]
    pub struct LenIo { read big: Option<Vec<u8>> }
}

#[derive(Deserialize)]
struct SizeConfig {
    bytes: usize,
}

/// Decodes a value of the configured size under `big`.
struct Seed(usize);
impl Build for Seed {
    type Config = SizeConfig;
    fn build(c: SizeConfig) -> Result<Self, BuildError> {
        Ok(Self(c.bytes))
    }
}
impl Decode for Seed {
    type Io<'a> = SeedIo<'a>;
    fn decode(&self, _: &Ctx, _: &Bytes, mut io: SeedIo<'_>) -> Result<(), NodeError> {
        io.set_big(vec![7; self.0]);
        Ok(())
    }
}

/// Changes `big` in place.
struct Grow;
impl Build for Grow {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Module for Grow {
    type Io<'a> = GrowIo<'a>;
    async fn call(&self, _: &Ctx, mut io: GrowIo<'_>) -> Result<(), NodeError> {
        if let Some(big) = io.big_mut() {
            big[0] = big[0].wrapping_add(1);
        }
        Ok(())
    }
}

/// Picks `grow`.
struct ToGrow;
impl Build for ToGrow {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl forkline_core::Branch for ToGrow {
    type Io<'a> = forkline_core::Empty<'a>;
    fn choose(&self, _: &Ctx, _: forkline_core::Empty<'_>) -> Result<&'static str, NodeError> {
        Ok("grow")
    }
}

struct Len;
impl Build for Len {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Encode for Len {
    type Io<'a> = LenIo<'a>;
    fn encode(&self, _: &Ctx, io: LenIo<'_>) -> Result<Reply, NodeError> {
        Ok(Reply::ok(io.big().map_or(0, Vec::len).to_string()))
    }
}

fn engine(bytes: usize, join: bool) -> Engine {
    let registry = Registry::builder()
        .decode::<Seed>("Seed")
        .module::<Grow>("Grow")
        .branch::<ToGrow>("ToGrow")
        .join::<Pass>("Pass")
        .encode::<Len>("Len")
        .terminal::<Fail>("Fail")
        .build()
        .unwrap();
    let (meet, j) = if join {
        (r#""grow -> j", "keep -> j", "j -> encode""#, "j = { module = \"Pass\" }\n")
    } else {
        (r#""grow -> encode", "keep -> encode""#, "")
    };
    let text = format!(
        "[plans.p]\nroot = \"decode\"\nterminal = \"error\"\ntime_budget_ms = 10000\n\
         links = [\"decode -> route\", \"route -> grow : grow\", \"route -> keep : keep\", {meet}]\n\
         [plans.p.nodes]\ndecode = {{ module = \"Seed\", config = {{ bytes = {bytes} }} }}\n\
         route = {{ module = \"ToGrow\" }}\ngrow = {{ module = \"Grow\" }}\nkeep = {{ module = \"Grow\" }}\n\
         {j}encode = {{ module = \"Len\" }}\nerror = {{ module = \"Fail\" }}\n"
    );
    Engine::new(Arc::new(registry), &PlansFile::from_toml_str(&text).unwrap()).unwrap()
}

fn median(engine: &Engine, rt: &tokio::runtime::Runtime, n: usize) -> Duration {
    let mut samples = Vec::with_capacity(n);
    rt.block_on(async {
        for _ in 0..n / 10 {
            black_box(engine.call("p", Request::in_process("")).await.unwrap());
        }
        for _ in 0..n {
            let started = Instant::now();
            black_box(engine.call("p", Request::in_process("")).await.unwrap());
            samples.push(started.elapsed());
        }
    });
    samples.sort_unstable();
    samples[n / 2]
}

fn main() {
    let rt = tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
    println!("median per request; the chosen arm changes the value in place once");
    println!("{:>10} | {:>14} | {:>14}", "value", "join after", "no join");
    for (bytes, n) in [(1 << 10, 50_000), (64 << 10, 10_000), (1 << 20, 2_000)] {
        let with = median(&engine(bytes, true), &rt, n);
        let without = median(&engine(bytes, false), &rt, n);
        let size = if bytes >= 1 << 20 { format!("{} MB", bytes >> 20) } else { format!("{} KB", bytes >> 10) };
        println!("{size:>10} | {:>11.1} µs | {:>11.1} µs", with.as_secs_f64() * 1e6, without.as_secs_f64() * 1e6);
    }
}
