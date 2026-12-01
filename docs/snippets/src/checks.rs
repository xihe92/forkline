//! Modules for the plans in `checks.toml`, which show each plan check on a
//! small example. They only declare what they read and write: the checks
//! look at contracts and links, never at what a module does.

use bytes::Bytes;
use forkline::{
    Branch, Build, BuildError, Ctx, Decode, Empty, Encode, Join, JoinStep, Module, MultiBranch, NoConfig, NodeError,
    PartialJoin, PlanError, Registry, RegistryError, Reply, Terminal,
};

forkline::interface! {
    /// Writes `price`.
    pub struct WritesPrice {
        engraved price: i64,
    }
}

forkline::interface! {
    /// May write `price`, and later nodes may change or erase it.
    pub struct DraftsPrice {
        tentative price: i64,
    }
}

forkline::interface! {
    /// May remove `price`.
    pub struct RemovesPrice {
        erased price: i64,
    }
}

forkline::interface! {
    /// Reads `price`, which must be there.
    pub struct ReadsPrice {
        read price: i64,
    }
}

macro_rules! no_config {
    ($($name:ident),*) => {$(
        impl Build for $name {
            type Config = NoConfig;
            fn build(_: NoConfig) -> Result<Self, BuildError> {
                Ok(Self)
            }
        }
    )*};
}

/// The root: decodes the request, writes nothing the examples use.
#[derive(Debug)]
pub struct Start;
/// Does something that touches no key the examples use.
#[derive(Debug)]
pub struct Step;
/// Writes `price`.
#[derive(Debug)]
pub struct WritePrice;
/// Writes `price` tentatively.
#[derive(Debug)]
pub struct DraftPrice;
/// May remove `price`.
#[derive(Debug)]
pub struct RemovePrice;
/// Reads `price`, which must be there.
#[derive(Debug)]
pub struct ReadPrice;
/// A branch: runs one of its arms.
#[derive(Debug)]
pub struct Pick;
/// A multibranch: runs any set of its arms.
#[derive(Debug)]
pub struct PickSome;
/// A join that reads nothing.
#[derive(Debug)]
pub struct Merge;
/// A partial join: may continue before every path arrives.
#[derive(Debug)]
pub struct FirstToArrive;
/// A join that reads `price`, which must be there, in `on_path`.
#[derive(Debug)]
pub struct MergeReadingPrice;
/// A join that engraves `price` from what its paths bring.
#[derive(Debug)]
pub struct SettlePrice;
/// The encode node.
#[derive(Debug)]
pub struct Answer;
/// The terminal node.
#[derive(Debug)]
pub struct Fail;

no_config!(
    Start,
    Step,
    WritePrice,
    DraftPrice,
    RemovePrice,
    ReadPrice,
    Pick,
    PickSome,
    Merge,
    FirstToArrive,
    MergeReadingPrice,
    SettlePrice,
    Answer,
    Fail
);

impl Decode for Start {
    type Io<'a> = Empty<'a>;
    fn decode(&self, _: &Ctx, _: &Bytes, _: Empty<'_>) -> Result<(), NodeError> {
        Ok(())
    }
}

impl Module for Step {
    type Io<'a> = Empty<'a>;
    async fn call(&self, _: &Ctx, _: Empty<'_>) -> Result<(), NodeError> {
        Ok(())
    }
}

impl Module for WritePrice {
    type Io<'a> = WritesPrice<'a>;
    async fn call(&self, _: &Ctx, mut io: WritesPrice<'_>) -> Result<(), NodeError> {
        io.set_price(1);
        Ok(())
    }
}

impl Module for DraftPrice {
    type Io<'a> = DraftsPrice<'a>;
    async fn call(&self, _: &Ctx, mut io: DraftsPrice<'_>) -> Result<(), NodeError> {
        io.set_price(1);
        Ok(())
    }
}

impl Module for RemovePrice {
    type Io<'a> = RemovesPrice<'a>;
    async fn call(&self, _: &Ctx, mut io: RemovesPrice<'_>) -> Result<(), NodeError> {
        io.unset_price();
        Ok(())
    }
}

impl Module for ReadPrice {
    type Io<'a> = ReadsPrice<'a>;
    async fn call(&self, _: &Ctx, _: ReadsPrice<'_>) -> Result<(), NodeError> {
        Ok(())
    }
}

impl Branch for Pick {
    type Io<'a> = Empty<'a>;
    fn choose(&self, _: &Ctx, _: Empty<'_>) -> Result<&'static str, NodeError> {
        Ok("")
    }
}

impl MultiBranch for PickSome {
    type Io<'a> = Empty<'a>;
    fn choose(&self, _: &Ctx, _: Empty<'_>) -> Result<Vec<&'static str>, NodeError> {
        Ok(Vec::new())
    }
}

impl Join for Merge {
    type Io<'a> = Empty<'a>;
    fn on_path(&self, _: &Ctx, _: &Empty<'_>, _: Empty<'_>) -> Result<(), NodeError> {
        Ok(())
    }
}

impl PartialJoin for FirstToArrive {
    type Io<'a> = Empty<'a>;
    fn on_path(&self, _: &Ctx, _: &Empty<'_>, _: Empty<'_>) -> Result<JoinStep, NodeError> {
        Ok(JoinStep::Done)
    }
}

impl Join for MergeReadingPrice {
    type Io<'a> = ReadsPrice<'a>;
    fn on_path(&self, _: &Ctx, _: &ReadsPrice<'_>, _: ReadsPrice<'_>) -> Result<(), NodeError> {
        Ok(())
    }
}

impl Join for SettlePrice {
    type Io<'a> = WritesPrice<'a>;
    fn on_path(&self, _: &Ctx, _: &WritesPrice<'_>, mut merged: WritesPrice<'_>) -> Result<(), NodeError> {
        merged.set_price(1);
        Ok(())
    }
}

impl Encode for Answer {
    type Io<'a> = Empty<'a>;
    fn encode(&self, _: &Ctx, _: Empty<'_>) -> Result<Reply, NodeError> {
        Ok(Reply::ok(""))
    }
}

impl Terminal for Fail {
    type Io<'a> = Empty<'a>;
    fn respond(&self, _: &Ctx, _: Empty<'_>, _: &PlanError) -> Result<Reply, NodeError> {
        Ok(Reply::ok(""))
    }
}

/// The modules the plans in `checks.toml` use.
pub fn registry() -> Result<Registry, RegistryError> {
    Registry::builder()
        .decode::<Start>("Start")
        .module::<Step>("Step")
        .module::<WritePrice>("WritePrice")
        .module::<DraftPrice>("DraftPrice")
        .module::<RemovePrice>("RemovePrice")
        .module::<ReadPrice>("ReadPrice")
        .branch::<Pick>("Pick")
        .multi_branch::<PickSome>("PickSome")
        .join::<Merge>("Merge")
        .partial_join::<FirstToArrive>("FirstToArrive")
        .join::<MergeReadingPrice>("MergeReadingPrice")
        .join::<SettlePrice>("SettlePrice")
        .encode::<Answer>("Answer")
        .terminal::<Fail>("Fail")
        .build()
}
