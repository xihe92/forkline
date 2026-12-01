//! The test kit on a module with a mock service, a join, and the edge cases.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]

use std::time::Duration;

use bytes::Bytes;
use forkline_core::{
    Branch, Build, BuildContext, BuildError, Ctx, Decode, Empty, Encode, ErrorKind, Join, JoinStep, Module, NoConfig,
    NodeError, PartialJoin, PlanError, Reply, ServiceRegistry, Status, Terminal,
};
use forkline_macros::interface;
use forkline_plan::OnConflict;
use forkline_services::{HttpClient, HttpRequest, HttpResponse, ServiceError, ServiceErrorKind};
use forkline_testkit::{Harness, TestError, inputs};
use serde::Deserialize;

interface! {
    #[forkline(crate = forkline_core)]
    pub struct LookupIo { read sku: String, engraved result_text: String }
}

#[derive(Deserialize)]
struct LookupConfig {
    service: String,
}

/// Calls `GET /price/{sku}` on its configured service.
struct Lookup {
    client: HttpClient,
}

impl Build for Lookup {
    type Config = LookupConfig;
    fn build_with(c: LookupConfig, cx: &BuildContext<'_>) -> Result<Self, BuildError> {
        Ok(Self { client: cx.service::<HttpClient>(&c.service)? })
    }
}

impl Module for Lookup {
    type Io<'a> = LookupIo<'a>;
    async fn call(&self, cx: &Ctx, mut io: LookupIo<'_>) -> Result<(), NodeError> {
        let sku = io.sku().clone();
        let text = self.client.get(cx, format!("/price/{sku}")).await?.text()?;
        io.set_result_text(text);
        Ok(())
    }
}

fn mock(delay_ms: u64) -> HttpClient {
    HttpClient::from_service(
        "prices",
        tower::service_fn(move |req: HttpRequest| async move {
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            match req.path.as_str() {
                "/price/tea" => Ok(HttpResponse::ok("350")),
                _ => Err(ServiceError::new(ServiceErrorKind::Status, "no such sku")),
            }
        }),
    )
}

#[tokio::test]
async fn a_module_with_a_mock_service() {
    let services = ServiceRegistry::new().with("prices", mock(0));
    let out = Harness::<Lookup>::from_config("service = \"prices\"", services.clone())
        .unwrap()
        .inputs(inputs! { sku: String::from("tea") })
        .run_module()
        .await
        .unwrap();
    assert_eq!(out.get::<String>("result_text").map(String::as_str), Some("350"));
    assert_eq!(out.changed(), ["result_text"]);

    let err = Harness::<Lookup>::from_config("service = \"prices\"", services)
        .unwrap()
        .input("sku", String::from("nut"))
        .run_module()
        .await
        .unwrap_err();
    assert_eq!(err.to_string(), "module: service `prices`: status: no such sku");
}

#[tokio::test]
async fn a_required_key_the_test_leaves_out_is_reported_not_read() {
    // `Lookup` reads `sku` as required. The engine never calls it without
    // `sku`, so neither does the harness: it names the missing key.
    let services = ServiceRegistry::new().with("prices", mock(0));
    let err = Harness::<Lookup>::from_config("service = \"prices\"", services).unwrap().run_module().await.unwrap_err();
    assert!(matches!(&err, TestError::Missing { key } if key == "sku"), "{err:?}");
    assert_eq!(
        err.to_string(),
        "reads `sku`, which the test didn't give; add it with `input` (for a join, `fork_base` or `path`)"
    );
}

#[tokio::test]
async fn a_missing_service_fails_at_build() {
    let err = Harness::<Lookup>::from_config("service = \"nope\"", ServiceRegistry::new()).unwrap_err();
    assert_eq!(err.to_string(), "build failed: service `nope` is not registered");
    let err = Harness::<Lookup>::from_config("srvice = 1", ServiceRegistry::new()).unwrap_err();
    assert!(matches!(err, TestError::Config(_)), "{err}");
}

#[tokio::test(start_paused = true)]
async fn the_budget_applies() {
    let services = ServiceRegistry::new().with("prices", mock(500));
    let err = Harness::<Lookup>::from_config("service = \"prices\"", services)
        .unwrap()
        .input("sku", String::from("tea"))
        .budget(Duration::from_millis(100))
        .run_module()
        .await
        .unwrap_err();
    // The client itself gives up at the request deadline.
    assert!(err.to_string().contains("deadline"), "{err}");
}

#[tokio::test]
async fn wrong_input_types_are_reported() {
    let services = ServiceRegistry::new().with("prices", mock(0));
    let err = Harness::<Lookup>::from_config("service = \"prices\"", services)
        .unwrap()
        .input("sku", 5u8)
        .run_module()
        .await
        .unwrap_err();
    assert_eq!(err.to_string(), "key `sku` is `alloc::string::String`, but the test gave a `u8`");
}

interface! {
    #[forkline(crate = forkline_core)]
    pub struct SumIo { tentative a: i64, tentative joined: i64 }
}

/// Adds up `a` over the paths and counts them in `joined`.
fn add(path: &SumIo<'_>, merged: &mut SumIo<'_>) -> i64 {
    let seen = merged.joined().copied().unwrap_or(0);
    let a = path.a().copied().unwrap_or(0);
    if seen == 0 {
        merged.set_a(a);
    } else if let Some(total) = merged.a_mut() {
        *total += a;
    }
    merged.set_joined(seen + 1);
    seen + 1
}

struct SumJoin;
impl Build for SumJoin {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Join for SumJoin {
    type Io<'a> = SumIo<'a>;
    fn on_path(&self, _: &Ctx, path: &SumIo<'_>, mut merged: SumIo<'_>) -> Result<(), NodeError> {
        add(path, &mut merged);
        Ok(())
    }
}

/// The same, continuing after `stop_after` paths.
struct SumFirst {
    stop_after: i64,
}
impl Build for SumFirst {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self { stop_after: 1 })
    }
}
impl PartialJoin for SumFirst {
    type Io<'a> = SumIo<'a>;
    fn on_path(&self, _: &Ctx, path: &SumIo<'_>, mut merged: SumIo<'_>) -> Result<JoinStep, NodeError> {
        let seen = add(path, &mut merged);
        Ok(if seen == self.stop_after { JoinStep::Done } else { JoinStep::Wait })
    }
}

#[test]
fn a_join_with_a_conflict_dropped() {
    let out = Harness::new(SumJoin)
        .fork_base(inputs! { a: 1i64, e: 1i64, f: 1i64 })
        .path(inputs! { a: 2i64, e: 2i64, f: 2i64 })
        .path(inputs! { a: 3i64, e: 3i64, g: 1i64 })
        .on_conflict(OnConflict::Drop)
        .run_join()
        .unwrap();
    assert_eq!(out.conflicts, ["e"]);
    let o = &out.outputs;
    assert_eq!((o.get::<i64>("a"), o.get::<i64>("f"), o.get::<i64>("g")), (Some(&5), Some(&2), Some(&1)));
    assert_eq!(o.present(), ["a", "f", "g", "joined"]);
    assert_eq!(out.paths_seen, 2);
}

#[test]
fn a_partial_join_that_is_done_ignores_later_paths() {
    let out = Harness::new(SumFirst { stop_after: 1 })
        .fork_base(inputs! { a: 1i64 })
        .path(inputs! { a: 2i64, f: 7i64 })
        .path(inputs! { a: 3i64, g: 9i64 })
        .run_partial_join()
        .unwrap();
    assert_eq!(out.paths_seen, 1);
    assert_eq!(out.outputs.get::<i64>("a"), Some(&2));
    assert!(out.outputs.contains("f") && !out.outputs.contains("g"));
}

interface! {
    #[forkline(crate = forkline_core)]
    pub struct BodyIo { engraved body: Bytes }
}
interface! {
    #[forkline(crate = forkline_core)]
    pub struct WantIo { read want: String }
}

struct Dec;
impl Build for Dec {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Decode for Dec {
    type Io<'a> = BodyIo<'a>;
    fn decode(&self, _: &Ctx, body: &Bytes, mut io: BodyIo<'_>) -> Result<(), NodeError> {
        io.set_body(body.clone());
        Ok(())
    }
}

struct Pick;
impl Build for Pick {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Branch for Pick {
    type Io<'a> = WantIo<'a>;
    fn choose(&self, _: &Ctx, io: WantIo<'_>) -> Result<&'static str, NodeError> {
        match io.want().as_str() {
            "express" => Ok("express"),
            _ => Ok("standard"),
        }
    }
}

struct Enc;
impl Build for Enc {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Encode for Enc {
    type Io<'a> = BodyIo<'a>;
    fn encode(&self, _: &Ctx, _: BodyIo<'_>) -> Result<Reply, NodeError> {
        Ok(Reply::ok("done"))
    }
}

struct Term;
impl Build for Term {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Terminal for Term {
    type Io<'a> = Empty<'a>;
    fn respond(&self, _: &Ctx, _: Empty<'_>, e: &PlanError) -> Result<Reply, NodeError> {
        Ok(Reply::error(e.kind, e.message.clone()))
    }
}

#[test]
fn decode_branch_encode_and_terminal() {
    let out = Harness::new(Dec).run_decode("hi").unwrap();
    assert_eq!(out.get::<Bytes>("body"), Some(&Bytes::from("hi")));
    assert_eq!(Harness::new(Pick).input("want", String::from("express")).run_branch().unwrap(), "express");
    assert_eq!(Harness::new(Enc).run_encode().unwrap().body, Bytes::from("done"));
    let error = PlanError { kind: ErrorKind::Deadline, node: "x".into(), message: "late".into() };
    let reply = Harness::new(Term).run_terminal(&error).unwrap();
    assert_eq!((reply.status, reply.body), (Status::Error(ErrorKind::Deadline), Bytes::from("late")));
}

/// Blocks the thread with a synchronous sleep: the bug `max_poll` catches.
struct Blocks;
impl Build for Blocks {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Module for Blocks {
    type Io<'a> = forkline_core::Empty<'a>;
    async fn call(&self, _: &Ctx, _: forkline_core::Empty<'_>) -> Result<(), NodeError> {
        std::thread::sleep(Duration::from_millis(30));
        Ok(())
    }
}

/// A decoder that blocks.
struct SlowDec;
impl Build for SlowDec {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Decode for SlowDec {
    type Io<'a> = BodyIo<'a>;
    fn decode(&self, _: &Ctx, body: &Bytes, mut io: BodyIo<'_>) -> Result<(), NodeError> {
        std::thread::sleep(Duration::from_millis(30));
        io.set_body(body.clone());
        Ok(())
    }
}

#[tokio::test]
async fn max_poll_fails_a_module_that_blocks() {
    let err = Harness::new(Blocks).max_poll(Duration::from_millis(10)).run_module().await.unwrap_err();
    assert!(err.to_string().contains("move blocking or CPU-heavy work to cx.blocking or a pool"), "{err}");
    let TestError::Blocked { took, limit } = err else { panic!("{err}") };
    assert!(took >= Duration::from_millis(30), "{took:?}");
    assert_eq!(limit, Duration::from_millis(10));
    assert!(Harness::new(Blocks).run_module().await.is_ok(), "off unless asked for");
}

#[tokio::test]
async fn max_poll_ignores_waiting() {
    // The mock service waits 50 ms, yielding the thread: not a blocking poll.
    let services = forkline_core::ServiceRegistry::new().with("prices", mock(50));
    let out = Harness::<Lookup>::from_config("service = \"prices\"", services)
        .unwrap()
        .max_poll(Duration::from_millis(10))
        .inputs(inputs! { sku: String::from("tea") })
        .run_module()
        .await
        .unwrap();
    assert_eq!(out.get::<String>("result_text").map(String::as_str), Some("350"));
}

#[test]
fn max_poll_covers_synchronous_modules() {
    let err = Harness::new(SlowDec).max_poll(Duration::from_millis(10)).run_decode("x").unwrap_err();
    assert!(matches!(err, TestError::Blocked { .. }), "{err}");
    assert!(Harness::new(SlowDec).max_poll(Duration::from_millis(100)).run_decode("x").is_ok());
}
