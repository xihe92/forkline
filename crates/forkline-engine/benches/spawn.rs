//! What `spawn = true` on a fork costs and what it buys.
//!
//! `cargo bench -p forkline-engine --bench spawn`
//!
//! A plan forks into N paths that each do one kind of work: nothing, a 1 ms
//! wait (standing in for a backend call), or a CPU loop with no `.await`. Each
//! shape runs with `spawn = false` and `spawn = true` on a multi-threaded
//! runtime with 4 workers, measured two ways:
//!
//! - alone: one request at a time, the latency a request sees when cores are
//!   idle;
//! - max: 64 requests in flight back to back, the most requests per second;
//! - busy: requests arriving at a fixed rate, 70% of the `spawn = false` max,
//!   each timed from its arrival, so time spent queued for a worker counts.
//!   (Back-to-back clients would hide that queueing: a request that never
//!   yields keeps its worker, and the clients waiting for one aren't timed.)
//!
//! Requests start from worker tasks, as a listener's do. The run prints a
//! table; it has no pass/fail limit and isn't part of the nightly gate.
#![allow(missing_docs, unreachable_pub, clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::hint::black_box;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use common::{Fail, In, Noop, Out, Pass};
use forkline_core::{Build, BuildError, Ctx, Empty, Module, NodeError, Registry};
use forkline_engine::{Engine, Request};
use forkline_plan::PlansFile;
use serde::Deserialize;

const WORKERS: usize = 4;
const CLIENTS: usize = 64;
const LOADED_FOR: Duration = Duration::from_secs(2);
/// Sequential requests per shape, capped by `SEQUENTIAL_FOR`.
const SEQUENTIAL: usize = 5_000;
const SEQUENTIAL_FOR: Duration = Duration::from_secs(2);

#[derive(Deserialize)]
struct WorkConfig {
    micros: u64,
}

/// Busy CPU for `micros`, with no `.await`.
struct Cpu(Duration);
impl Build for Cpu {
    type Config = WorkConfig;
    fn build(c: WorkConfig) -> Result<Self, BuildError> {
        Ok(Self(Duration::from_micros(c.micros)))
    }
}
impl Module for Cpu {
    type Io<'a> = Empty<'a>;
    async fn call(&self, _: &Ctx, _: Empty<'_>) -> Result<(), NodeError> {
        let started = Instant::now();
        let mut x = 0u64;
        while started.elapsed() < self.0 {
            for i in 0..64 {
                x = black_box(x.wrapping_mul(31).wrapping_add(i));
            }
        }
        black_box(x);
        Ok(())
    }
}

/// Waits `micros` without using a thread, like a backend call.
struct Wait(Duration);
impl Build for Wait {
    type Config = WorkConfig;
    fn build(c: WorkConfig) -> Result<Self, BuildError> {
        Ok(Self(Duration::from_micros(c.micros)))
    }
}
impl Module for Wait {
    type Io<'a> = Empty<'a>;
    async fn call(&self, _: &Ctx, _: Empty<'_>) -> Result<(), NodeError> {
        tokio::time::sleep(self.0).await;
        Ok(())
    }
}

fn registry() -> Arc<Registry> {
    Arc::new(
        Registry::builder()
            .decode::<In>("In")
            .module::<Noop>("Noop")
            .module::<Cpu>("Cpu")
            .module::<Wait>("Wait")
            .join::<Pass>("Pass")
            .encode::<Out>("Out")
            .terminal::<Fail>("Fail")
            .build()
            .unwrap(),
    )
}

/// decode forks into `width` paths running `path`, then a join and encode.
fn plan(width: usize, path: &str, spawn: bool) -> String {
    let mut links = Vec::new();
    let mut nodes = String::new();
    for i in 0..width {
        links.push(format!("\"decode -> p{i}\", \"p{i} -> join\""));
        nodes.push_str(&format!("p{i} = {path}\n"));
    }
    format!(
        "[plans.p]\nroot = \"decode\"\nterminal = \"error\"\ntime_budget_ms = 60000\n\
         links = [{}, \"join -> encode\"]\n[plans.p.nodes]\n\
         decode = {{ module = \"In\", spawn = {spawn} }}\njoin = {{ module = \"Pass\" }}\n\
         encode = {{ module = \"Out\" }}\nerror = {{ module = \"Fail\" }}\n{nodes}",
        links.join(", ")
    )
}

fn percentile(sorted: &[Duration], p: f64) -> Duration {
    let rank = ((p / 100.0) * sorted.len() as f64).ceil() as usize;
    sorted[rank.clamp(1, sorted.len()) - 1]
}

async fn one(engine: &Engine) {
    let reply = engine.call("p", Request::in_process(Bytes::from_static(b"x"))).await.unwrap();
    black_box(reply);
}

/// One request at a time, from a worker task.
async fn sequential(engine: Arc<Engine>) -> Vec<Duration> {
    tokio::spawn(async move {
        for _ in 0..200 {
            one(&engine).await;
        }
        let mut samples = Vec::with_capacity(SEQUENTIAL);
        let began = Instant::now();
        while samples.len() < SEQUENTIAL && began.elapsed() < SEQUENTIAL_FOR {
            let started = Instant::now();
            one(&engine).await;
            samples.push(started.elapsed());
        }
        samples
    })
    .await
    .unwrap()
}

/// Requests per second with `CLIENTS` loops, each sending its next request
/// when the last one returns.
async fn max_rate(engine: Arc<Engine>) -> f64 {
    let began = Instant::now();
    let clients: Vec<_> = (0..CLIENTS)
        .map(|_| {
            let engine = engine.clone();
            tokio::spawn(async move {
                let mut done = 0u64;
                while began.elapsed() < LOADED_FOR {
                    one(&engine).await;
                    done += 1;
                }
                done
            })
        })
        .collect();
    let mut total = 0;
    for c in clients {
        total += c.await.unwrap();
    }
    total as f64 / began.elapsed().as_secs_f64()
}

/// Starts `rate` requests per second, each on its own task like a new
/// connection's, and times each from when it was due to arrive. A separate
/// thread paces the arrivals with a spin wait: Tokio's timer only ticks once
/// per millisecond, which would start requests in batches.
fn at_rate(rt: &tokio::runtime::Runtime, engine: Arc<Engine>, rate: f64) -> Vec<Duration> {
    let handle = rt.handle().clone();
    let total = (rate * LOADED_FOR.as_secs_f64()) as u64;
    let handles = std::thread::spawn(move || {
        let began = Instant::now();
        let mut handles = Vec::with_capacity(total as usize);
        for i in 0..total {
            let arrival = began + Duration::from_secs_f64(i as f64 / rate);
            while Instant::now() < arrival {
                std::hint::spin_loop();
            }
            let engine = engine.clone();
            handles.push(handle.spawn(async move {
                one(&engine).await;
                arrival.elapsed()
            }));
        }
        handles
    })
    .join()
    .unwrap();
    rt.block_on(async {
        let mut samples = Vec::with_capacity(handles.len());
        for h in handles {
            samples.push(h.await.unwrap());
        }
        samples
    })
}

fn us(d: Duration) -> String {
    let us = d.as_secs_f64() * 1e6;
    if us < 100.0 { format!("{us:.1} µs") } else { format!("{:.2} ms", us / 1000.0) }
}

fn main() {
    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(WORKERS).enable_all().build().unwrap();
    let registry = registry();
    let shapes = [
        ("no work", "{ module = \"Noop\" }"),
        ("1 ms wait", "{ module = \"Wait\", config = { micros = 1000 } }"),
        ("50 µs CPU", "{ module = \"Cpu\", config = { micros = 50 } }"),
        ("500 µs CPU", "{ module = \"Cpu\", config = { micros = 500 } }"),
    ];
    println!(
        "{WORKERS} worker threads; max: {CLIENTS} requests in flight; busy: 70% of the spawn = false max; {}s each",
        LOADED_FOR.as_secs()
    );
    println!(
        "{:<12} {:>5} {:>6} | {:>10} {:>10} | {:>10} | {:>10} {:>10} {:>10}",
        "paths do", "paths", "spawn", "alone p50", "alone p99", "max r/s", "busy r/s", "busy p50", "busy p99"
    );
    for (name, path) in shapes {
        for width in [2, 4] {
            let mut busy_rate = 0.0;
            for spawn in [false, true] {
                let text = plan(width, path, spawn);
                let engine =
                    Arc::new(Engine::new(registry.clone(), &PlansFile::from_toml_str(&text).unwrap()).unwrap());
                let mut alone = rt.block_on(sequential(engine.clone()));
                alone.sort_unstable();
                let max = rt.block_on(max_rate(engine.clone()));
                if !spawn {
                    busy_rate = max * 0.7;
                }
                let mut busy = at_rate(&rt, engine, busy_rate);
                busy.sort_unstable();
                println!(
                    "{name:<12} {width:>5} {:>6} | {:>10} {:>10} | {:>10.0} | {:>10.0} {:>10} {:>10}",
                    if spawn { "true" } else { "false" },
                    us(percentile(&alone, 50.0)),
                    us(percentile(&alone, 99.0)),
                    max,
                    busy_rate,
                    us(percentile(&busy, 50.0)),
                    us(percentile(&busy, 99.0)),
                );
            }
        }
    }
}
