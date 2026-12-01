//! The engine checks a node's required keys (`read k: T`) before it calls
//! the module, so a required read's getter never finds the key missing. The
//! plan checks prove the keys are there; this guards against a bug in them.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]

use std::cell::Cell;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use forkline::node::erased::{DynDecode, DynJoin, DynModule, Whole};
use forkline::{
    Build, BuildError, Ctx, Decode, ErrorKind, Join, Module, NoConfig, NodeError, RequestEnv, RequestId, RequestMap,
};
use tokio_util::sync::CancellationToken;

fn cx() -> Ctx {
    Ctx::new(
        RequestId(1),
        Arc::from("p"),
        tracing::Span::none(),
        tokio::time::Instant::now() + Duration::from_secs(1),
        CancellationToken::new(),
        RequestEnv::in_process(),
    )
}

forkline::interface! {
    pub struct PriceIo {
        read price: i64,
        read coupon: Option<String>,
    }
}

thread_local! {
    /// Whether the module ran; per thread, since tests run in parallel.
    static CALLED: Cell<bool> = const { Cell::new(false) };
}

fn called() -> bool {
    CALLED.with(|c| c.replace(false))
}

struct Reader;
impl Build for Reader {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Module for Reader {
    type Io<'a> = PriceIo<'a>;
    async fn call(&self, _: &Ctx, io: PriceIo<'_>) -> Result<(), NodeError> {
        CALLED.with(|c| c.set(true));
        let _ = io.price();
        Ok(())
    }
}
impl Decode for Reader {
    type Io<'a> = PriceIo<'a>;
    fn decode(&self, _: &Ctx, _: &Bytes, io: PriceIo<'_>) -> Result<(), NodeError> {
        CALLED.with(|c| c.set(true));
        let _ = io.price();
        Ok(())
    }
}
impl Join for Reader {
    type Io<'a> = PriceIo<'a>;
    fn on_path(&self, _: &Ctx, path: &PriceIo<'_>, merged: PriceIo<'_>) -> Result<(), NodeError> {
        CALLED.with(|c| c.set(true));
        let _ = (path.price(), merged.price());
        Ok(())
    }
}

fn with_price() -> RequestMap {
    let mut map = RequestMap::with_slots(2);
    map.set(0, 7_i64);
    map
}

fn assert_refused(result: Result<(), NodeError>) {
    let e = result.unwrap_err();
    assert_eq!(e.kind(), ErrorKind::Internal);
    assert!(e.message().contains("reads `price`, but it is missing"), "{}", e.message());
    assert!(!called(), "the module was called without its required key");
}

#[tokio::test]
async fn a_module_whose_required_key_is_missing_is_not_called() {
    let cx = cx();
    // Present: the module runs; the optional key may be absent.
    DynModule::dyn_call(&Reader, &cx, &mut with_price(), &[0, 1]).await.unwrap();
    assert!(called());
    // Missing: refused with an error naming the key.
    assert_refused(DynModule::dyn_call(&Reader, &cx, &mut RequestMap::with_slots(2), &[0, 1]).await);
    assert_refused(DynDecode::dyn_decode(&Reader, &cx, &Bytes::new(), &mut RequestMap::with_slots(2), &[0, 1]));
}

#[test]
fn a_join_checks_both_the_arriving_path_and_the_merged_map() {
    let cx = cx();
    let join = Whole(Reader);
    join.dyn_on_path(&cx, &mut with_price(), &mut with_price(), &[0, 1]).unwrap();
    assert!(called());
    let missing_on_path = join.dyn_on_path(&cx, &mut RequestMap::with_slots(2), &mut with_price(), &[0, 1]);
    assert_refused(missing_on_path.map(|_| ()));
    let missing_where_parted = join.dyn_on_path(&cx, &mut with_price(), &mut RequestMap::with_slots(2), &[0, 1]);
    assert_refused(missing_where_parted.map(|_| ()));
}
