//! Differential test on arbitrary plan graphs. `semantics.rs` builds plans
//! from nested pieces; this one draws any directed acyclic graph of steps,
//! branches, multibranches and joins, keeps the ones the plan rules accept,
//! and runs each through the engine and through a model of the documented
//! semantics. That reaches shapes nesting can't: a join fed by links from
//! different depths, joins inside joins owned by the same node, a branch arm
//! that also feeds another arm, links that skip levels.
//!
//! What is compared: whether the request succeeds; the reply; and, when it
//! succeeds, the map every step saw, detached paths included. Steps log what
//! they see, and most nodes get extra leaf steps that only log, so a wrong
//! map anywhere shows.
//!
//! The model: nodes run in a topological order. A node runs once per path
//! arriving at it; a fork sends a copy of its path down every link, a branch
//! down its chosen one, a multibranch down its chosen ones. A join runs once
//! if any path arrives, merging them against the path at its owner (the
//! nearest node every route to it passes through), with the merge rules: a
//! key the join wrote keeps its value, a key no path changed since the owner
//! keeps the owner's, a key the arriving paths changed to the same change or
//! all removed takes that, and anything else is a conflict. A failure, or a
//! conflict under "error", fails the request if the node can reach the reply;
//! otherwise it ends that path and stops every join it could reach, which
//! then never fires.
//!
//! `GRAPH_CASES` sets the number of graphs (default 1,500; about two thirds
//! pass the plan checks and run); `GRAPH_WHY` prints why the others were
//! rejected.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use forkline_core::{
    Branch, Build, BuildError, Ctx, Decode, Empty, Encode, Join, Module, MultiBranch, NodeError, PlanError, Registry,
    Reply, Status, Terminal,
};
use forkline_engine::{Engine, Request};
use forkline_macros::interface;
use forkline_plan::PlansFile;
use proptest::prelude::*;
use proptest::sample::Index;
use serde::Deserialize;

const KEYS: usize = 3;

interface! {
    #[forkline(crate = forkline_core)]
    pub struct Keys {
        tentative k0: Vec<u32>,
        tentative k1: Vec<u32>,
        tentative k2: Vec<u32>,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
enum Op {
    Set,
    Change,
    Remove,
}

fn show(v: Option<&Vec<u32>>) -> String {
    v.map_or_else(|| "-".into(), |v| v.iter().map(u32::to_string).collect::<Vec<_>>().join("."))
}

interface! {
    #[forkline(crate = forkline_core)]
    pub struct Seen {
        read k0: Option<Vec<u32>>,
        read k1: Option<Vec<u32>>,
        read k2: Option<Vec<u32>>,
    }
}

fn seen(io: &Seen<'_>) -> String {
    format!("k0={}|k1={}|k2={}", show(io.k0()), show(io.k1()), show(io.k2()))
}

/// What the steps saw in the request being run.
static LOG: Mutex<Vec<String>> = Mutex::new(Vec::new());

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StepConfig {
    id: u32,
    ops: Vec<(usize, Op)>,
    fail: bool,
    delay_ms: u64,
}

/// Applies one operation to one key of a step's view. A key the step
/// doesn't touch is read only; one it removes is `erased`; one it only sets,
/// when the step engraves, is `engraved`; any other it touches is
/// `tentative`. A contract has one word per key.
macro_rules! on {
    (read, $io:ident, $set:ident, $mut_:ident, $unset:ident, $op:expr, $id:expr) => {{
        let _ = $op;
        unreachable!("a step reads only the keys it doesn't touch")
    }};
    (erased, $io:ident, $set:ident, $mut_:ident, $unset:ident, $op:expr, $id:expr) => {
        match $op {
            Op::Remove => $io.$unset(),
            Op::Set | Op::Change => unreachable!("an erased key is only removed"),
        }
    };
    ($writes:ident, $io:ident, $set:ident, $mut_:ident, $unset:ident, $op:expr, $id:expr) => {
        match $op {
            Op::Set => $io.$set(vec![$id]),
            Op::Change => {
                if let Some(v) = $io.$mut_() {
                    v.push($id);
                }
            }
            Op::Remove => unreachable!("only an erased key is removed"),
        }
    };
}

/// One step module per mix of words for the three keys, named after it:
/// `StepNTG` reads `k0` only, writes `k1` tentatively and engraves `k2`.
macro_rules! steps {
    ($($name:ident $io:ident [$w0:ident $t0:ty, $w1:ident $t1:ty, $w2:ident $t2:ty]),* $(,)?) => {
        $(
            interface! {
                #[forkline(crate = forkline_core)]
                pub struct $io { $w0 k0: $t0, $w1 k1: $t1, $w2 k2: $t2, }
            }
            struct $name(StepConfig);
            impl Build for $name {
                type Config = StepConfig;
                fn build(c: StepConfig) -> Result<Self, BuildError> {
                    Ok(Self(c))
                }
            }
            impl Module for $name {
                type Io<'a> = $io<'a>;
                async fn call(&self, _: &Ctx, #[allow(unused_mut)] mut io: $io<'_>) -> Result<(), NodeError> {
                    LOG.lock().unwrap().push(format!(
                        "s{}:k0={}|k1={}|k2={}",
                        self.0.id, show(io.k0()), show(io.k1()), show(io.k2())
                    ));
                    if self.0.delay_ms > 0 {
                        tokio::time::sleep(Duration::from_millis(self.0.delay_ms)).await;
                    }
                    if self.0.fail {
                        return Err(NodeError::msg("failed on purpose"));
                    }
                    for &(key, op) in &self.0.ops {
                        match key {
                            0 => on!($w0, io, set_k0, k0_mut, unset_k0, op, self.0.id),
                            1 => on!($w1, io, set_k1, k1_mut, unset_k1, op, self.0.id),
                            _ => on!($w2, io, set_k2, k2_mut, unset_k2, op, self.0.id),
                        }
                    }
                    Ok(())
                }
            }
        )*
        /// Registers every step module.
        fn with_steps(mut b: forkline_core::RegistryBuilder) -> forkline_core::RegistryBuilder {
            $(b = b.module::<$name>(stringify!($name));)*
            b
        }
    };
}

steps!(
    StepNNN StepNNNIo [read Option<Vec<u32>>, read Option<Vec<u32>>, read Option<Vec<u32>>],
    StepNNT StepNNTIo [read Option<Vec<u32>>, read Option<Vec<u32>>, tentative Vec<u32>],
    StepNNE StepNNEIo [read Option<Vec<u32>>, read Option<Vec<u32>>, erased Vec<u32>],
    StepNNG StepNNGIo [read Option<Vec<u32>>, read Option<Vec<u32>>, engraved Vec<u32>],
    StepNTN StepNTNIo [read Option<Vec<u32>>, tentative Vec<u32>, read Option<Vec<u32>>],
    StepNTT StepNTTIo [read Option<Vec<u32>>, tentative Vec<u32>, tentative Vec<u32>],
    StepNTE StepNTEIo [read Option<Vec<u32>>, tentative Vec<u32>, erased Vec<u32>],
    StepNTG StepNTGIo [read Option<Vec<u32>>, tentative Vec<u32>, engraved Vec<u32>],
    StepNEN StepNENIo [read Option<Vec<u32>>, erased Vec<u32>, read Option<Vec<u32>>],
    StepNET StepNETIo [read Option<Vec<u32>>, erased Vec<u32>, tentative Vec<u32>],
    StepNEE StepNEEIo [read Option<Vec<u32>>, erased Vec<u32>, erased Vec<u32>],
    StepNEG StepNEGIo [read Option<Vec<u32>>, erased Vec<u32>, engraved Vec<u32>],
    StepNGN StepNGNIo [read Option<Vec<u32>>, engraved Vec<u32>, read Option<Vec<u32>>],
    StepNGT StepNGTIo [read Option<Vec<u32>>, engraved Vec<u32>, tentative Vec<u32>],
    StepNGE StepNGEIo [read Option<Vec<u32>>, engraved Vec<u32>, erased Vec<u32>],
    StepNGG StepNGGIo [read Option<Vec<u32>>, engraved Vec<u32>, engraved Vec<u32>],
    StepTNN StepTNNIo [tentative Vec<u32>, read Option<Vec<u32>>, read Option<Vec<u32>>],
    StepTNT StepTNTIo [tentative Vec<u32>, read Option<Vec<u32>>, tentative Vec<u32>],
    StepTNE StepTNEIo [tentative Vec<u32>, read Option<Vec<u32>>, erased Vec<u32>],
    StepTNG StepTNGIo [tentative Vec<u32>, read Option<Vec<u32>>, engraved Vec<u32>],
    StepTTN StepTTNIo [tentative Vec<u32>, tentative Vec<u32>, read Option<Vec<u32>>],
    StepTTT StepTTTIo [tentative Vec<u32>, tentative Vec<u32>, tentative Vec<u32>],
    StepTTE StepTTEIo [tentative Vec<u32>, tentative Vec<u32>, erased Vec<u32>],
    StepTTG StepTTGIo [tentative Vec<u32>, tentative Vec<u32>, engraved Vec<u32>],
    StepTEN StepTENIo [tentative Vec<u32>, erased Vec<u32>, read Option<Vec<u32>>],
    StepTET StepTETIo [tentative Vec<u32>, erased Vec<u32>, tentative Vec<u32>],
    StepTEE StepTEEIo [tentative Vec<u32>, erased Vec<u32>, erased Vec<u32>],
    StepTEG StepTEGIo [tentative Vec<u32>, erased Vec<u32>, engraved Vec<u32>],
    StepTGN StepTGNIo [tentative Vec<u32>, engraved Vec<u32>, read Option<Vec<u32>>],
    StepTGT StepTGTIo [tentative Vec<u32>, engraved Vec<u32>, tentative Vec<u32>],
    StepTGE StepTGEIo [tentative Vec<u32>, engraved Vec<u32>, erased Vec<u32>],
    StepTGG StepTGGIo [tentative Vec<u32>, engraved Vec<u32>, engraved Vec<u32>],
    StepENN StepENNIo [erased Vec<u32>, read Option<Vec<u32>>, read Option<Vec<u32>>],
    StepENT StepENTIo [erased Vec<u32>, read Option<Vec<u32>>, tentative Vec<u32>],
    StepENE StepENEIo [erased Vec<u32>, read Option<Vec<u32>>, erased Vec<u32>],
    StepENG StepENGIo [erased Vec<u32>, read Option<Vec<u32>>, engraved Vec<u32>],
    StepETN StepETNIo [erased Vec<u32>, tentative Vec<u32>, read Option<Vec<u32>>],
    StepETT StepETTIo [erased Vec<u32>, tentative Vec<u32>, tentative Vec<u32>],
    StepETE StepETEIo [erased Vec<u32>, tentative Vec<u32>, erased Vec<u32>],
    StepETG StepETGIo [erased Vec<u32>, tentative Vec<u32>, engraved Vec<u32>],
    StepEEN StepEENIo [erased Vec<u32>, erased Vec<u32>, read Option<Vec<u32>>],
    StepEET StepEETIo [erased Vec<u32>, erased Vec<u32>, tentative Vec<u32>],
    StepEEE StepEEEIo [erased Vec<u32>, erased Vec<u32>, erased Vec<u32>],
    StepEEG StepEEGIo [erased Vec<u32>, erased Vec<u32>, engraved Vec<u32>],
    StepEGN StepEGNIo [erased Vec<u32>, engraved Vec<u32>, read Option<Vec<u32>>],
    StepEGT StepEGTIo [erased Vec<u32>, engraved Vec<u32>, tentative Vec<u32>],
    StepEGE StepEGEIo [erased Vec<u32>, engraved Vec<u32>, erased Vec<u32>],
    StepEGG StepEGGIo [erased Vec<u32>, engraved Vec<u32>, engraved Vec<u32>],
    StepGNN StepGNNIo [engraved Vec<u32>, read Option<Vec<u32>>, read Option<Vec<u32>>],
    StepGNT StepGNTIo [engraved Vec<u32>, read Option<Vec<u32>>, tentative Vec<u32>],
    StepGNE StepGNEIo [engraved Vec<u32>, read Option<Vec<u32>>, erased Vec<u32>],
    StepGNG StepGNGIo [engraved Vec<u32>, read Option<Vec<u32>>, engraved Vec<u32>],
    StepGTN StepGTNIo [engraved Vec<u32>, tentative Vec<u32>, read Option<Vec<u32>>],
    StepGTT StepGTTIo [engraved Vec<u32>, tentative Vec<u32>, tentative Vec<u32>],
    StepGTE StepGTEIo [engraved Vec<u32>, tentative Vec<u32>, erased Vec<u32>],
    StepGTG StepGTGIo [engraved Vec<u32>, tentative Vec<u32>, engraved Vec<u32>],
    StepGEN StepGENIo [engraved Vec<u32>, erased Vec<u32>, read Option<Vec<u32>>],
    StepGET StepGETIo [engraved Vec<u32>, erased Vec<u32>, tentative Vec<u32>],
    StepGEE StepGEEIo [engraved Vec<u32>, erased Vec<u32>, erased Vec<u32>],
    StepGEG StepGEGIo [engraved Vec<u32>, erased Vec<u32>, engraved Vec<u32>],
    StepGGN StepGGNIo [engraved Vec<u32>, engraved Vec<u32>, read Option<Vec<u32>>],
    StepGGT StepGGTIo [engraved Vec<u32>, engraved Vec<u32>, tentative Vec<u32>],
    StepGGE StepGGEIo [engraved Vec<u32>, engraved Vec<u32>, erased Vec<u32>],
    StepGGG StepGGGIo [engraved Vec<u32>, engraved Vec<u32>, engraved Vec<u32>],
);

/// The step module for `ops`: per key, `N` untouched, `E` removed, `G`
/// engraved (only set, when `engrave`), `T` otherwise.
fn step_module(ops: &[(usize, Op)], engrave: bool) -> String {
    let letters: String = (0..KEYS)
        .map(|k| {
            let on_k: Vec<Op> = ops.iter().filter(|(key, _)| *key == k).map(|(_, op)| *op).collect();
            if on_k.is_empty() {
                'N'
            } else if on_k.contains(&Op::Remove) {
                'E'
            } else if engrave && on_k.iter().all(|op| *op == Op::Set) {
                'G'
            } else {
                'T'
            }
        })
        .collect();
    format!("Step{letters}")
}

/// Drops sets and changes of a key the same step removes: a key has one
/// access word in a contract, so a step either removes a key or writes it.
fn one_word_per_key(mut ops: Vec<(usize, Op)>) -> Vec<(usize, Op)> {
    let removed: Vec<usize> = ops.iter().filter(|(_, op)| *op == Op::Remove).map(|(k, _)| *k).collect();
    ops.retain(|(k, op)| *op == Op::Remove || !removed.contains(k));
    ops
}

/// Starts every request with k0 = [0] and k1 = [0].
struct Start;
impl Build for Start {
    type Config = forkline_core::NoConfig;
    fn build(_: forkline_core::NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Decode for Start {
    type Io<'a> = Keys<'a>;
    fn decode(&self, _: &Ctx, _: &Bytes, mut io: Keys<'_>) -> Result<(), NodeError> {
        io.set_k0(vec![0]);
        io.set_k1(vec![0]);
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct JoinConfig {
    id: u32,
}

/// A join that writes `[id]` to one key, tentatively, or touches none; its
/// contract names only the key it writes.
macro_rules! joins {
    ($($name:ident $io:ident [$($w:ident $k:ident),*] $write:expr;)*) => {$(
        interface! {
            #[forkline(crate = forkline_core)]
            pub struct $io { $($w $k: Vec<u32>,)* }
        }
        struct $name(JoinConfig);
        impl Build for $name {
            type Config = JoinConfig;
            fn build(c: JoinConfig) -> Result<Self, BuildError> {
                Ok(Self(c))
            }
        }
        impl Join for $name {
            type Io<'a> = $io<'a>;
            fn on_path(&self, _: &Ctx, _: &$io<'_>, #[allow(unused_mut)] mut merged: $io<'_>) -> Result<(), NodeError> {
                let write: fn(&mut $io<'_>, u32) = $write;
                write(&mut merged, self.0.id);
                Ok(())
            }
        }
    )*};
}

joins! {
    MergeJoin MergeJoinIo [] |_, _| {};
    MergeJoinW0 MergeJoinW0Io [tentative k0] |m, id| m.set_k0(vec![id]);
    MergeJoinW1 MergeJoinW1Io [tentative k1] |m, id| m.set_k1(vec![id]);
    MergeJoinW2 MergeJoinW2Io [tentative k2] |m, id| m.set_k2(vec![id]);
}

#[derive(Deserialize)]
struct PickConfig {
    labels: Vec<String>,
}
struct Pick(&'static str);
impl Build for Pick {
    type Config = PickConfig;
    fn build(c: PickConfig) -> Result<Self, BuildError> {
        Ok(Self(Box::leak(c.labels.into_iter().next().unwrap_or_default().into_boxed_str())))
    }
}
impl Branch for Pick {
    type Io<'a> = Empty<'a>;
    fn choose(&self, _: &Ctx, _: Empty<'_>) -> Result<&'static str, NodeError> {
        Ok(self.0)
    }
}
struct MultiPick(Vec<&'static str>);
impl Build for MultiPick {
    type Config = PickConfig;
    fn build(c: PickConfig) -> Result<Self, BuildError> {
        Ok(Self(c.labels.into_iter().map(|l| &*Box::leak(l.into_boxed_str())).collect()))
    }
}
impl MultiBranch for MultiPick {
    type Io<'a> = Empty<'a>;
    fn choose(&self, _: &Ctx, _: Empty<'_>) -> Result<Vec<&'static str>, NodeError> {
        Ok(self.0.clone())
    }
}

struct Dump;
impl Build for Dump {
    type Config = forkline_core::NoConfig;
    fn build(_: forkline_core::NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Encode for Dump {
    type Io<'a> = Seen<'a>;
    fn encode(&self, _: &Ctx, io: Seen<'_>) -> Result<Reply, NodeError> {
        Ok(Reply::ok(seen(&io)))
    }
}

struct Fail;
impl Build for Fail {
    type Config = forkline_core::NoConfig;
    fn build(_: forkline_core::NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Terminal for Fail {
    type Io<'a> = Empty<'a>;
    fn respond(&self, _: &Ctx, _: Empty<'_>, e: &PlanError) -> Result<Reply, NodeError> {
        Ok(Reply::error(e.kind, e.to_string()))
    }
}

fn registry() -> Arc<Registry> {
    Arc::new(
        with_steps(Registry::builder())
            .decode::<Start>("Start")
            .join::<MergeJoin>("MergeJoin")
            .join::<MergeJoinW0>("MergeJoinW0")
            .join::<MergeJoinW1>("MergeJoinW1")
            .join::<MergeJoinW2>("MergeJoinW2")
            .branch::<Pick>("Pick")
            .multi_branch::<MultiPick>("MultiPick")
            .encode::<Dump>("Dump")
            .terminal::<Fail>("Fail")
            .build()
            .unwrap(),
    )
}

// ------------------------------------------------------------------ graphs

#[derive(Clone, Debug)]
enum Kind {
    Decode,
    Step {
        ops: Vec<(usize, Op)>,
        fail: bool,
        delay_ms: u64,
        spawn: bool,
        /// Engraves the keys it only sets.
        engrave: bool,
    },
    /// Chooses the child at this index.
    Branch(Index),
    /// Chooses the children whose bit is set.
    Multi {
        mask: u8,
        spawn: bool,
    },
    Join(Option<usize>),
    Encode,
}

#[derive(Clone, Debug)]
struct Graph {
    kinds: Vec<Kind>,
    /// Parents of each node, all earlier in the list.
    parents: Vec<Vec<usize>>,
    drop: bool,
}

impl Graph {
    fn children(&self, n: usize) -> Vec<usize> {
        (0..self.kinds.len()).filter(|&c| self.parents[c].contains(&n)).collect()
    }

    /// Whether `child` gets the path leaving `n`.
    fn sends(&self, n: usize, child: usize) -> bool {
        let kids = self.children(n);
        let at = kids.iter().position(|&c| c == child).unwrap();
        match &self.kinds[n] {
            Kind::Branch(i) => i.index(kids.len()) == at,
            Kind::Multi { mask, .. } => mask & (1 << at) != 0,
            _ => true,
        }
    }

    fn text(&self) -> String {
        let mut links = Vec::new();
        for (c, ps) in self.parents.iter().enumerate() {
            for &p in ps {
                let label = match self.kinds[p] {
                    Kind::Branch(_) | Kind::Multi { .. } => {
                        format!(" : l{}", self.children(p).iter().position(|&x| x == c).unwrap())
                    }
                    _ => String::new(),
                };
                links.push(format!("\"n{p} -> n{c}{label}\""));
            }
        }
        let nodes: Vec<String> = self
            .kinds
            .iter()
            .enumerate()
            .map(|(i, k)| {
                let body = match k {
                    Kind::Decode => "module = \"Start\"".to_owned(),
                    Kind::Encode => "module = \"Dump\"".to_owned(),
                    Kind::Step { ops, fail, delay_ms, spawn, engrave } => {
                        let module = step_module(ops, *engrave);
                        let ops: Vec<String> = ops.iter().map(|(k, op)| format!("[{k}, \"{op:?}\"]")).collect();
                        format!(
                            "module = \"{module}\", spawn = {spawn}, config = {{ id = {i}, ops = [{}], fail = {fail}, delay_ms = {delay_ms} }}",
                            ops.join(", ")
                        )
                    }
                    Kind::Branch(at) => {
                        let kids = self.children(i).len();
                        format!("module = \"Pick\", config = {{ labels = [\"l{}\"] }}", at.index(kids.max(1)))
                    }
                    Kind::Multi { mask, spawn } => {
                        let labels: Vec<String> = (0..self.children(i).len())
                            .filter(|b| mask & (1 << b) != 0)
                            .map(|b| format!("\"l{b}\""))
                            .collect();
                        format!("module = \"MultiPick\", spawn = {spawn}, config = {{ labels = [{}] }}", labels.join(", "))
                    }
                    Kind::Join(writes) => {
                        let w = writes.map_or_else(String::new, |k| format!("W{k}"));
                        format!("module = \"MergeJoin{w}\", config = {{ id = {i} }}")
                    }
                };
                format!("n{i} = {{ {body} }}")
            })
            .collect();
        format!(
            "[plans.p]\nroot = \"n0\"\nterminal = \"err\"\ntime_budget_ms = 10000\non_conflict = \"{}\"\nlinks = [{}]\n\
             [plans.p.nodes]\n{}\nerr = {{ module = \"Fail\" }}\n",
            if self.drop { "drop" } else { "error" },
            links.join(", "),
            nodes.join("\n")
        )
    }

    /// Immediate dominators; nodes come in topological order.
    fn idom(&self) -> Vec<Option<usize>> {
        let mut idom: Vec<Option<usize>> = vec![None; self.kinds.len()];
        for v in 1..self.kinds.len() {
            let chain = |idom: &Vec<Option<usize>>, mut x: usize| {
                let mut c = vec![x];
                while let Some(d) = idom[x] {
                    c.push(d);
                    x = d;
                }
                c
            };
            let mut common: Option<Vec<usize>> = None;
            for &p in &self.parents[v] {
                let c = chain(&idom, p);
                common = Some(match common {
                    None => c,
                    Some(prev) => prev.into_iter().filter(|x| c.contains(x)).collect(),
                });
            }
            idom[v] = common.and_then(|c| c.first().copied());
        }
        idom
    }

    /// Whether each node can reach the encode node (the last one).
    fn reaches_reply(&self) -> Vec<bool> {
        let n = self.kinds.len();
        let encode = self.kinds.iter().position(|k| matches!(k, Kind::Encode)).unwrap();
        let mut r = vec![false; n];
        r[encode] = true;
        for v in (0..n).rev() {
            if self.children(v).iter().any(|&c| r[c]) {
                r[v] = true;
            }
        }
        r
    }
}

fn op() -> impl Strategy<Value = (usize, Op)> {
    (0..KEYS, prop_oneof![Just(Op::Set), Just(Op::Change), Just(Op::Remove)])
}

fn graph() -> impl Strategy<Value = Graph> {
    (4usize..11, any::<bool>()).prop_flat_map(|(n, drop)| {
        let step = (
            proptest::collection::vec(op(), 0..3),
            proptest::bool::weighted(0.03),
            0u64..3,
            any::<bool>(),
            proptest::bool::weighted(0.4),
        )
            .prop_map(|(ops, fail, delay_ms, spawn, engrave)| Kind::Step {
                ops: one_word_per_key(ops),
                fail,
                delay_ms,
                spawn,
                engrave,
            });
        let kind = prop_oneof![
            4 => step,
            1 => any::<Index>().prop_map(Kind::Branch),
            1 => (any::<u8>(), any::<bool>()).prop_map(|(mask, spawn)| Kind::Multi { mask, spawn }),
            2 => proptest::option::weighted(0.3, 0..KEYS).prop_map(Kind::Join),
        ];
        let middle = proptest::collection::vec(kind, n - 2);
        let links = proptest::collection::vec(
            (any::<Index>(), any::<Index>(), any::<bool>(), proptest::bool::weighted(0.8)),
            n,
        );
        let probes = proptest::collection::vec(proptest::bool::weighted(0.5), n);
        (middle, links, probes).prop_map(move |(middle, links, probes)| {
            let mut kinds = vec![Kind::Decode];
            kinds.extend(middle);
            kinds.push(Kind::Encode);
            let mut parents = vec![Vec::new()];
            for (v, &(a, b, two, _)) in links.iter().enumerate().skip(1) {
                let mut ps = vec![a.index(v)];
                let q = b.index(v);
                if two && q != ps[0] {
                    ps.push(q);
                }
                ps.sort_unstable();
                parents.push(ps);
            }
            parents[n - 1].truncate(1);
            let mut g = Graph { kinds, parents, drop };
            // Mostly valid shapes: most nodes with two incoming links become
            // joins, a join needs two, and a branch somewhere to go.
            for (v, &(_, _, _, make_join)) in links.iter().enumerate().take(n - 1).skip(1) {
                let ps = g.parents[v].len();
                let kids = g.children(v).len();
                let plain = Kind::Step { ops: Vec::new(), fail: false, delay_ms: 0, spawn: false, engrave: false };
                g.kinds[v] = match g.kinds[v].clone() {
                    Kind::Join(_) if ps < 2 => plain,
                    Kind::Branch(_) | Kind::Multi { .. } if kids == 0 => plain,
                    Kind::Step { .. } if ps >= 2 && make_join => Kind::Join(None),
                    k => k,
                };
            }
            // Leaves that only log, under nodes that aren't branches.
            for v in 0..n - 1 {
                if probes[v] && !matches!(g.kinds[v], Kind::Branch(_) | Kind::Multi { .. }) {
                    g.kinds.push(Kind::Step {
                        ops: Vec::new(),
                        fail: false,
                        delay_ms: 0,
                        spawn: false,
                        engrave: false,
                    });
                    g.parents.push(vec![v]);
                }
            }
            // `spawn` is only allowed where paths part.
            for v in 0..g.kinds.len() {
                let kids = g.children(v).len();
                if let Kind::Step { spawn, .. } | Kind::Multi { spawn, .. } = &mut g.kinds[v] {
                    *spawn &= kids >= 2;
                }
            }
            g
        })
    })
}

// ------------------------------------------------------------------- model

#[derive(Clone, Debug)]
struct Val {
    contents: Option<Vec<u32>>,
    change: u64,
}

#[derive(Clone, Debug)]
struct Token {
    keys: [Val; KEYS],
}

impl Token {
    fn show(&self) -> String {
        let s = |i: usize| show(self.keys[i].contents.as_ref());
        format!("k0={}|k1={}|k2={}", s(0), s(1), s(2))
    }
}

/// What the model expects: the reply body or a failure, and the sorted log.
fn model(g: &Graph) -> (Result<String, ()>, Vec<String>) {
    let n = g.kinds.len();
    let idom = g.idom();
    let reaches = g.reaches_reply();
    let mut outputs: Vec<Vec<Token>> = vec![Vec::new(); n];
    let mut since = vec![0u64; n];
    let seq = std::cell::Cell::new(0u64);
    let mut failed = false;
    // Joins a failed detached path could reach: they never fire.
    let mut stopped = vec![false; n];
    let reach = |from: usize| -> Vec<usize> {
        let mut seen = vec![false; n];
        let mut stack = vec![from];
        while let Some(x) = stack.pop() {
            for c in g.children(x) {
                if !seen[c] {
                    seen[c] = true;
                    stack.push(c);
                }
            }
        }
        (0..n).filter(|&x| seen[x]).collect()
    };
    let stop_after = |v: usize, stopped: &mut Vec<bool>| {
        for j in std::iter::once(v).chain(reach(v)) {
            if matches!(g.kinds[j], Kind::Join(_)) {
                stopped[j] = true;
            }
        }
    };
    let mut reply = None;
    let mut log = Vec::new();
    let change = || {
        seq.set(seq.get() + 1);
        seq.get()
    };
    for v in 0..n {
        let mut arrivals = Vec::new();
        if v == 0 {
            let start = |c: Option<Vec<u32>>| Val { contents: c, change: 0 };
            arrivals.push(Token { keys: [start(Some(vec![0])), start(Some(vec![0])), start(None)] });
        }
        for &p in &g.parents[v] {
            if g.sends(p, v) {
                arrivals.extend(outputs[p].iter().cloned());
            }
        }
        if !arrivals.is_empty() {
            match &g.kinds[v] {
                Kind::Decode | Kind::Branch(_) | Kind::Multi { .. } => outputs[v] = arrivals,
                Kind::Encode => reply = Some(arrivals[0].show()),
                Kind::Step { ops, fail, .. } => {
                    for mut t in arrivals {
                        log.push(format!("s{v}:{}", t.show()));
                        if *fail {
                            failed |= reaches[v];
                            if !reaches[v] {
                                stop_after(v, &mut stopped);
                            }
                            continue;
                        }
                        for &(key, op) in ops {
                            match op {
                                Op::Set => t.keys[key] = Val { contents: Some(vec![v as u32]), change: change() },
                                Op::Change => {
                                    if let Some(mut c) = t.keys[key].contents.clone() {
                                        c.push(v as u32);
                                        t.keys[key] = Val { contents: Some(c), change: change() };
                                    }
                                }
                                Op::Remove => t.keys[key] = Val { contents: None, change: change() },
                            }
                        }
                        outputs[v].push(t);
                    }
                }
                Kind::Join(_) if stopped[v] => {}
                Kind::Join(writes) => {
                    let owner = idom[v].unwrap();
                    let mut merged = outputs[owner][0].clone();
                    let base_since = since[owner];
                    let mut ok = true;
                    for key in 0..KEYS {
                        if *writes == Some(key) {
                            for _ in &arrivals {
                                merged.keys[key] = Val { contents: Some(vec![v as u32]), change: change() };
                            }
                            continue;
                        }
                        let changed: Vec<&Val> =
                            arrivals.iter().map(|a| &a.keys[key]).filter(|x| x.change > base_since).collect();
                        let Some(first) = changed.first() else { continue };
                        if changed.iter().all(|x| x.change == first.change)
                            || changed.iter().all(|x| x.contents.is_none())
                        {
                            merged.keys[key] = (*first).clone();
                        } else if g.drop {
                            merged.keys[key] = Val { contents: None, change: change() };
                        } else {
                            failed |= reaches[v];
                            if !reaches[v] {
                                stop_after(v, &mut stopped);
                            }
                            ok = false;
                            break;
                        }
                    }
                    if ok {
                        outputs[v].push(merged);
                    }
                }
            }
        }
        since[v] = seq.get();
    }
    log.sort();
    match (failed, reply) {
        (false, Some(body)) => (Ok(body), log),
        _ => (Err(()), log),
    }
}

// --------------------------------------------------------------- the test

fn run(engine: &Engine, threads: usize) -> (Status, String, Vec<String>) {
    let rt = if threads == 0 {
        tokio::runtime::Builder::new_current_thread().enable_time().start_paused(true).build().unwrap()
    } else {
        tokio::runtime::Builder::new_multi_thread().worker_threads(threads).enable_time().build().unwrap()
    };
    LOG.lock().unwrap().clear();
    let reply = rt.block_on(engine.call("p", Request::in_process(""))).unwrap();
    rt.block_on(engine.wait_detached());
    let mut log = std::mem::take(&mut *LOG.lock().unwrap());
    log.sort();
    (reply.status, String::from_utf8_lossy(&reply.body).into_owned(), log)
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: std::env::var("GRAPH_CASES").ok().and_then(|v| v.parse().ok()).unwrap_or(1500),
        ..ProptestConfig::default()
    })]

    #[test]
    fn the_engine_matches_the_model_on_any_graph(g in graph()) {
        let text = g.text();
        let plans = PlansFile::from_toml_str(&text).unwrap();
        // Only what the plan rules accept; `rules.rs` checks the rules.
        let engine = match Engine::new(registry(), &plans) {
            Ok(e) => e,
            Err(d) => {
                if std::env::var_os("GRAPH_WHY").is_some() {
                    for line in d.to_string().lines() {
                        let m = line.split(": ").nth(1).unwrap_or(line);
                        let m: String = m.chars().filter(|c| !c.is_ascii_digit()).collect();
                        println!("WHY {}", m.split(',').next().unwrap_or(&m));
                    }
                }
                return Ok(());
            }
        };
        let (want, want_log) = model(&g);
        for threads in [0, 4] {
            let (status, body, log) = run(&engine, threads);
            match &want {
                Ok(want) => {
                    prop_assert_eq!(status, Status::Ok, "model: {}\nengine: {}\n{}", want, body, text);
                    prop_assert_eq!(&body, want, "\n{}", text);
                    prop_assert_eq!(&log, &want_log, "what the steps saw\n{}", text);
                }
                Err(()) => prop_assert!(
                    matches!(status, Status::Error(_)),
                    "model: error\nengine: {:?} {}\n{}",
                    status,
                    body,
                    text
                ),
            }
        }
    }
}
