//! The raw request body is released as soon as the decode node returns, not
//! held until the plan ends, so a large request costs its parsed form only.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]

mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use forkline_core::{Build, BuildError, Ctx, Decode, Encode, Module, NoConfig, NodeError, Registry, Reply};
use forkline_engine::{Engine, LoadInput, Request};
use forkline_macros::interface;
use forkline_plan::PlansFile;

/// Set when the body's buffer is freed.
static BODY_FREED: AtomicBool = AtomicBool::new(false);

/// A body buffer that records when it is freed.
struct Tracked(Vec<u8>);
impl AsRef<[u8]> for Tracked {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}
impl Drop for Tracked {
    fn drop(&mut self) {
        BODY_FREED.store(true, Ordering::SeqCst);
    }
}

interface! {
    #[forkline(crate = forkline_core)]
    pub struct LenIo { out len: u64 }
}
interface! {
    #[forkline(crate = forkline_core)]
    pub struct SeenIo { in len: u64, out freed: bool }
}
interface! {
    #[forkline(crate = forkline_core)]
    pub struct ReplyIo { in len: u64, in freed: bool }
}

/// Keeps only the body's length, not the body.
struct LenDecoder;
impl Build for LenDecoder {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Decode for LenDecoder {
    type Io<'a> = LenIo<'a>;
    fn decode(&self, _: &Ctx, body: &Bytes, mut io: LenIo<'_>) -> Result<(), NodeError> {
        io.set_len(body.len() as u64);
        Ok(())
    }
}

/// Records whether the body was already freed when it ran.
struct Observe;
impl Build for Observe {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Module for Observe {
    type Io<'a> = SeenIo<'a>;
    async fn call(&self, _: &Ctx, mut io: SeenIo<'_>) -> Result<(), NodeError> {
        io.set_freed(BODY_FREED.load(Ordering::SeqCst));
        Ok(())
    }
}

struct Encoder;
impl Build for Encoder {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Encode for Encoder {
    type Io<'a> = ReplyIo<'a>;
    fn encode(&self, _: &Ctx, io: ReplyIo<'_>) -> Result<Reply, NodeError> {
        Ok(Reply::ok(format!("{} {}", io.len().copied().unwrap_or(0), io.freed().copied().unwrap_or(false))))
    }
}

struct Terminal;
impl Build for Terminal {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl forkline_core::Terminal for Terminal {
    type Io<'a> = forkline_core::Empty<'a>;
    fn respond(&self, _: &Ctx, _: forkline_core::Empty<'_>, e: &forkline_core::PlanError) -> Result<Reply, NodeError> {
        Ok(Reply::error(e.kind, e.message.clone()))
    }
}

#[tokio::test]
async fn the_body_is_freed_before_the_node_after_decode_runs() {
    let registry = Registry::builder()
        .decode::<LenDecoder>("LenDecoder")
        .module::<Observe>("Observe")
        .encode::<Encoder>("Encoder")
        .terminal::<Terminal>("Terminal")
        .build()
        .unwrap();
    // A straight chain: before the fix the body lived until the plan ended.
    let plans = PlansFile::from_toml_str(
        "[plans.p]\nroot = \"decode\"\nterminal = \"error\"\n\
         links = [\"decode -> observe\", \"observe -> encode\"]\n[plans.p.nodes]\n\
         decode = { module = \"LenDecoder\" }\nobserve = { module = \"Observe\" }\n\
         encode = { module = \"Encoder\" }\nerror = { module = \"Terminal\" }\n",
    )
    .unwrap();
    let engine = Engine::builder(Arc::new(registry))
        .build(LoadInput { plans: &plans, services: Arc::default(), config_hash: 0 })
        .unwrap();

    let body = Bytes::from_owner(Tracked(vec![b'x'; 1 << 20]));
    let reply = engine.call("p", Request::in_process(body)).await.unwrap();
    assert_eq!(reply.body, Bytes::from("1048576 true"));
    support::assert_settled().await;
}
