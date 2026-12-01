//! Differential test: random plans of every shape the plan rules allow, run
//! through the engine and through a small reference model of the documented
//! semantics, request by request. The model shares no code with the engine.
//!
//! What a plan can contain: nodes that set, change in place or remove keys,
//! or fail; forks (with or without `spawn`, with detached arms, with or
//! without a join of their own, or with their paths going straight on to an
//! enclosing join); branches with and without a join; multibranches choosing
//! any set of arms, none included; joins that touch no keys or write one.
//!
//! What is compared: whether the request succeeds, and if it does, the value
//! of every key in the reply.
//!
//! The model, from the book's rules:
//! - a node runs when the path reaching it runs; a fork runs every arm, a
//!   branch its chosen arm, a multibranch its chosen arms;
//! - each path carries its own map; a change is visible on that path only;
//! - a join merges the paths that arrive against the map at its owning
//!   divergence point: keys the join wrote keep its value; keys no path
//!   changed keep the base's; keys changed on paths that all hold the same
//!   value (the same change, or all removed) take it; other keys are
//!   conflicts, failing the request or dropped;
//! - "changed" means changed since the owning divergence point, including
//!   changes made before an inner fork whose paths go straight on;
//! - a join with no arriving path never fires, and its path ends there;
//! - a failure on a path that can reach the reply fails the request; one on
//!   a detached path doesn't; so does a request no path can finish.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use forkline_core::{
    Branch, Build, BuildError, Ctx, Decode, Empty, Encode, Join, Module, MultiBranch, NodeError, PlanError, Registry,
    Reply, Status, Terminal,
};
use forkline_engine::{Engine, Request};
use forkline_macros::interface;
use forkline_plan::PlansFile;
use proptest::collection::vec;
use proptest::prelude::*;
use proptest::test_runner::TestCaseError;
use serde::Deserialize;

const KEYS: usize = 4;

interface! {
    #[forkline(crate = forkline_core)]
    pub struct Keys {
        tentative k0: Vec<u32>,
        tentative k1: Vec<u32>,
        tentative k2: Vec<u32>,
        tentative k3: Vec<u32>,
    }
}

/// What a node does to one key.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
enum Op {
    /// `set_k(vec![id])`.
    Set,
    /// `k_mut()` and push `id`; nothing if the key is absent.
    Change,
    /// `unset_k()`.
    Remove,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StepConfig {
    id: u32,
    ops: Vec<(usize, Op)>,
    fail: bool,
    delay_ms: u64,
}

/// Applies one operation to one key of a step's view. A key the step
/// removes is `erased` in its contract and is never set or changed there; any
/// other key it touches is `tentative`.
macro_rules! on {
    (tentative, $io:ident, $set:ident, $mut_:ident, $unset:ident, $op:expr, $id:expr) => {
        match $op {
            Op::Set => $io.$set(vec![$id]),
            Op::Change => {
                if let Some(v) = $io.$mut_() {
                    v.push($id);
                }
            }
            Op::Remove => unreachable!("a tentative key is never removed"),
        }
    };
    (erased, $io:ident, $set:ident, $mut_:ident, $unset:ident, $op:expr, $id:expr) => {
        match $op {
            Op::Remove => $io.$unset(),
            Op::Set | Op::Change => unreachable!("an erased key is only removed"),
        }
    };
}

/// One step module per mix of tentative and erased keys, named after it:
/// `StepTE..` has `k0` tentative, `k1` erased, and so on.
macro_rules! steps {
    ($($name:ident $io:ident [$w0:ident $w1:ident $w2:ident $w3:ident]),* $(,)?) => {$(
        interface! {
            #[forkline(crate = forkline_core)]
            pub struct $io { $w0 k0: Vec<u32>, $w1 k1: Vec<u32>, $w2 k2: Vec<u32>, $w3 k3: Vec<u32>, }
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
            async fn call(&self, _: &Ctx, mut io: $io<'_>) -> Result<(), NodeError> {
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
                        2 => on!($w2, io, set_k2, k2_mut, unset_k2, op, self.0.id),
                        _ => on!($w3, io, set_k3, k3_mut, unset_k3, op, self.0.id),
                    }
                }
                Ok(())
            }
        }
    )*};
}

steps!(
    StepTTTT StepTTTTIo [tentative tentative tentative tentative],
    StepTTTE StepTTTEIo [tentative tentative tentative erased],
    StepTTET StepTTETIo [tentative tentative erased tentative],
    StepTTEE StepTTEEIo [tentative tentative erased erased],
    StepTETT StepTETTIo [tentative erased tentative tentative],
    StepTETE StepTETEIo [tentative erased tentative erased],
    StepTEET StepTEETIo [tentative erased erased tentative],
    StepTEEE StepTEEEIo [tentative erased erased erased],
    StepETTT StepETTTIo [erased tentative tentative tentative],
    StepETTE StepETTEIo [erased tentative tentative erased],
    StepETET StepETETIo [erased tentative erased tentative],
    StepETEE StepETEEIo [erased tentative erased erased],
    StepEETT StepEETTIo [erased erased tentative tentative],
    StepEETE StepEETEIo [erased erased tentative erased],
    StepEEET StepEEETIo [erased erased erased tentative],
    StepEEEE StepEEEEIo [erased erased erased erased],
);

/// The step module for `ops`: a key it removes is erased, any other tentative.
fn step_module(ops: &[(usize, Op)]) -> String {
    let letters: String =
        (0..KEYS).map(|k| if ops.iter().any(|&(key, op)| key == k && op == Op::Remove) { 'E' } else { 'T' }).collect();
    format!("Step{letters}")
}

/// Drops sets and changes of a key the same step removes: a key has one
/// access word in a contract, so a step either removes a key or writes it.
fn one_word_per_key(mut ops: Vec<(usize, Op)>) -> Vec<(usize, Op)> {
    let removed: Vec<usize> = ops.iter().filter(|(_, op)| *op == Op::Remove).map(|(k, _)| *k).collect();
    ops.retain(|(k, op)| *op == Op::Remove || !removed.contains(k));
    ops
}

/// Sets a key of the full view (the joins only set).
fn apply(io: &mut Keys<'_>, key: usize, op: Op, id: u32) {
    match key {
        0 => on!(tentative, io, set_k0, k0_mut, unset_k0, op, id),
        1 => on!(tentative, io, set_k1, k1_mut, unset_k1, op, id),
        2 => on!(tentative, io, set_k2, k2_mut, unset_k2, op, id),
        _ => on!(tentative, io, set_k3, k3_mut, unset_k3, op, id),
    }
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
    /// The key the join writes on every arriving path, if any.
    writes: Option<usize>,
}

/// Touches no key, or writes `[id]` to one key on every arriving path.
struct MergeJoin(JoinConfig);
impl Build for MergeJoin {
    type Config = JoinConfig;
    fn build(c: JoinConfig) -> Result<Self, BuildError> {
        Ok(Self(c))
    }
}
impl Join for MergeJoin {
    type Io<'a> = Keys<'a>;
    fn on_path(&self, _: &Ctx, _: &Keys<'_>, mut merged: Keys<'_>) -> Result<(), NodeError> {
        if let Some(key) = self.0.writes {
            apply(&mut merged, key, Op::Set, self.0.id);
        }
        Ok(())
    }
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

/// Prints every key: `k0=0.4|k1=-|...`.
struct Dump;
impl Build for Dump {
    type Config = forkline_core::NoConfig;
    fn build(_: forkline_core::NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
fn show(v: Option<&Vec<u32>>) -> String {
    v.map_or_else(|| "-".into(), |v| v.iter().map(u32::to_string).collect::<Vec<_>>().join("."))
}
impl Encode for Dump {
    type Io<'a> = Keys<'a>;
    fn encode(&self, _: &Ctx, io: Keys<'_>) -> Result<Reply, NodeError> {
        Ok(Reply::ok(format!("k0={}|k1={}|k2={}|k3={}", show(io.k0()), show(io.k1()), show(io.k2()), show(io.k3()))))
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
        Registry::builder()
            .decode::<Start>("Start")
            .module::<StepTTTT>("StepTTTT")
            .module::<StepTTTE>("StepTTTE")
            .module::<StepTTET>("StepTTET")
            .module::<StepTTEE>("StepTTEE")
            .module::<StepTETT>("StepTETT")
            .module::<StepTETE>("StepTETE")
            .module::<StepTEET>("StepTEET")
            .module::<StepTEEE>("StepTEEE")
            .module::<StepETTT>("StepETTT")
            .module::<StepETTE>("StepETTE")
            .module::<StepETET>("StepETET")
            .module::<StepETEE>("StepETEE")
            .module::<StepEETT>("StepEETT")
            .module::<StepEETE>("StepEETE")
            .module::<StepEEET>("StepEEET")
            .module::<StepEEEE>("StepEEEE")
            .join::<MergeJoin>("MergeJoin")
            .branch::<Pick>("Pick")
            .multi_branch::<MultiPick>("MultiPick")
            .encode::<Dump>("Dump")
            .terminal::<Fail>("Fail")
            .build()
            .unwrap(),
    )
}

// ------------------------------------------------------------------ shapes

/// A node's work.
#[derive(Clone, Debug)]
struct Work {
    ops: Vec<(usize, Op)>,
    fail: bool,
    delay_ms: u64,
}

#[derive(Clone, Debug)]
enum Sp {
    Leaf(Work),
    Seq(Box<Sp>, Box<Sp>),
    /// A fork: the fork node's work, arms (each maybe detached), `spawn`,
    /// the join's written key, and whether its paths go straight on to an
    /// enclosing join instead of a join of their own (where one encloses it).
    Par {
        fork: Work,
        arms: Vec<(Sp, bool)>,
        spawn: bool,
        writes: Option<usize>,
        straight_on: bool,
    },
    /// A branch: arms, the chosen one, and its join (`None`: the arms meet at
    /// whatever comes next; `Some(writes)`: a join writing that key or none).
    Choice {
        arms: Vec<Sp>,
        chosen: usize,
        join: Option<Option<usize>>,
    },
    /// A multibranch: arms, which are chosen (possibly none), `spawn`, and
    /// the join's written key.
    Multi {
        arms: Vec<Sp>,
        picked: Vec<bool>,
        spawn: bool,
        writes: Option<usize>,
    },
}

fn work() -> impl Strategy<Value = Work> {
    let op = prop_oneof![Just(Op::Set), Just(Op::Change), Just(Op::Remove)];
    (vec((0..KEYS, op), 0..3), proptest::bool::weighted(0.03), 0u64..3).prop_map(|(ops, fail, delay_ms)| Work {
        ops: one_word_per_key(ops),
        fail,
        delay_ms,
    })
}

fn writes() -> impl Strategy<Value = Option<usize>> {
    prop_oneof![3 => Just(None), 1 => (0..KEYS).prop_map(Some)]
}

fn shape() -> impl Strategy<Value = Sp> {
    work().prop_map(Sp::Leaf).prop_recursive(4, 40, 3, |inner| {
        prop_oneof![
            (inner.clone(), inner.clone()).prop_map(|(a, b)| Sp::Seq(Box::new(a), Box::new(b))),
            (
                work(),
                vec((inner.clone(), proptest::bool::weighted(0.15)), 2..=3),
                any::<bool>(),
                writes(),
                proptest::bool::weighted(0.4)
            )
                .prop_map(|(fork, mut arms, spawn, writes, straight_on)| {
                    arms[0].1 = false; // at least one arm reaches on
                    Sp::Par { fork, arms, spawn, writes, straight_on }
                }),
            (
                vec(inner.clone(), 2..=3),
                any::<proptest::sample::Index>(),
                prop_oneof![Just(None), writes().prop_map(Some)]
            )
                .prop_map(|(arms, i, join)| Sp::Choice { chosen: i.index(arms.len()), arms, join }),
            (vec(inner, 2..=3), vec(proptest::bool::weighted(0.6), 3), any::<bool>(), writes()).prop_map(
                |(arms, mut picked, spawn, writes)| {
                    picked.truncate(arms.len());
                    Sp::Multi { arms, picked, spawn, writes }
                }
            ),
        ]
    })
}

// ------------------------------------------------------------------- model

/// One key's value in the model: its contents, or removed, and the id of the
/// change that made it (two paths agree when they hold the same change).
#[derive(Clone, Debug, PartialEq, Eq)]
struct Val {
    contents: Option<Vec<u32>>,
    change: u64,
}

/// A path in the model.
#[derive(Clone, Debug)]
struct Token {
    keys: [Val; KEYS],
}

impl Token {
    fn show(&self) -> String {
        let s = |i: usize| show(self.keys[i].contents.as_ref());
        format!("k0={}|k1={}|k2={}|k3={}", s(0), s(1), s(2), s(3))
    }
}

#[derive(Default)]
struct Builder {
    links: Vec<String>,
    nodes: Vec<String>,
    next: u32,
    /// Change ids; also the order changes happened in.
    changes: u64,
    /// A node that can reach the reply failed, or a join on such a path hit
    /// a conflict with `on_conflict = "error"`.
    failed: bool,
    drop_conflicts: bool,
}

impl Builder {
    fn fresh(&mut self, prefix: &str) -> (String, u32) {
        self.next += 1;
        (format!("{prefix}{}", self.next), self.next)
    }

    fn link(&mut self, from: &str, to: &str, label: Option<&str>) {
        match label {
            Some(l) => self.links.push(format!("\"{from} -> {to} : {l}\"")),
            None => self.links.push(format!("\"{from} -> {to}\"")),
        }
    }

    fn link_all(&mut self, entries: &[(String, Option<String>)], to: &str) {
        for (from, label) in entries {
            self.link(from, to, label.as_deref());
        }
    }

    fn change(&mut self) -> u64 {
        self.changes += 1;
        self.changes
    }

    /// Add a step node doing `w`; run it on `input` in the model.
    fn step(
        &mut self,
        w: &Work,
        entries: &[(String, Option<String>)],
        spawn: bool,
        input: Option<Token>,
        reaches: bool,
    ) -> (String, Option<Token>) {
        let (name, id) = self.fresh("s");
        let ops: Vec<String> = w.ops.iter().map(|(k, op)| format!("[{k}, \"{op:?}\"]")).collect();
        self.nodes.push(format!(
            "{name} = {{ module = \"{}\", spawn = {spawn}, config = {{ id = {id}, ops = [{}], fail = {}, delay_ms = {} }} }}",
            step_module(&w.ops),
            ops.join(", "),
            w.fail,
            w.delay_ms
        ));
        self.link_all(entries, &name);
        let out = input.and_then(|mut t| {
            if w.fail {
                self.failed |= reaches;
                return None;
            }
            for &(key, op) in &w.ops {
                match op {
                    Op::Set => t.keys[key] = Val { contents: Some(vec![id]), change: self.change() },
                    Op::Change => {
                        if let Some(mut v) = t.keys[key].contents.clone() {
                            v.push(id);
                            t.keys[key] = Val { contents: Some(v), change: self.change() };
                        }
                    }
                    Op::Remove => t.keys[key] = Val { contents: None, change: self.change() },
                }
            }
            Some(t)
        });
        (name, out)
    }

    /// Add a join after `exits`; merge `arrivals` against `base` in the model.
    #[allow(clippy::too_many_arguments)]
    fn join(
        &mut self,
        exits: &[String],
        writes: Option<usize>,
        base: Option<&Token>,
        since: u64,
        arrivals: Vec<Token>,
        reaches: bool,
    ) -> (String, Option<Token>) {
        let (name, id) = self.fresh("j");
        let w = writes.map_or_else(|| "".to_owned(), |k| format!(", writes = {k}"));
        self.nodes.push(format!("{name} = {{ module = \"MergeJoin\", config = {{ id = {id}{w} }} }}"));
        for e in exits {
            self.link(e, &name, None);
        }
        let Some(base) = base else { return (name, None) };
        if arrivals.is_empty() {
            return (name, None); // nothing arrives: the join never fires
        }
        let mut merged = base.clone();
        let mut written = [false; KEYS];
        if let Some(k) = writes {
            for _ in &arrivals {
                merged.keys[k] = Val { contents: Some(vec![id]), change: self.change() };
            }
            written[k] = true;
        }
        for key in 0..KEYS {
            if written[key] {
                continue;
            }
            let changed: Vec<&Val> = arrivals.iter().map(|a| &a.keys[key]).filter(|v| v.change > since).collect();
            let Some(first) = changed.first() else { continue };
            let agree =
                changed.iter().all(|v| v.change == first.change) || changed.iter().all(|v| v.contents.is_none());
            if agree {
                merged.keys[key] = (*first).clone();
            } else if self.drop_conflicts {
                merged.keys[key] = Val { contents: None, change: self.change() };
            } else {
                self.failed |= reaches;
                return (name, None);
            }
        }
        (name, Some(merged))
    }

    /// Add `sp` after `entries`; run it on `input` in the model. Returns the
    /// exit nodes and the paths leaving them. `reaches`: these nodes can
    /// reach the reply. `into_join`: the exits go straight into a join.
    fn build(
        &mut self,
        sp: &Sp,
        entries: &[(String, Option<String>)],
        input: Option<Token>,
        reaches: bool,
        into_join: bool,
    ) -> (Vec<String>, Vec<Token>) {
        match sp {
            Sp::Leaf(w) => {
                let (name, out) = self.step(w, entries, false, input, reaches);
                (vec![name], out.into_iter().collect())
            }
            Sp::Seq(a, b) => {
                let (exits, tokens) = self.build(a, entries, input, reaches, false);
                let next: Vec<(String, Option<String>)> = exits.into_iter().map(|e| (e, None)).collect();
                self.build(b, &next, tokens.into_iter().next(), reaches, into_join)
            }
            Sp::Par { fork, arms, spawn, writes, straight_on } => {
                let (fork_node, base) = self.step(fork, entries, *spawn, input, reaches);
                let since = self.changes;
                let start = [(fork_node.clone(), None)];
                let mut exits = Vec::new();
                let mut arrivals = Vec::new();
                // An inner fork's paths may go straight on to this fork's join
                // only if two or more arms reach it; otherwise every path there
                // comes through that inner fork, which then owns the join.
                let reaching = arms.iter().filter(|(_, detached)| !detached).count();
                for (arm, detached) in arms {
                    let (e, t) = self.build(arm, &start, base.clone(), reaches && !detached, reaching >= 2);
                    if !detached {
                        exits.extend(e);
                        arrivals.extend(t);
                    }
                }
                if (*straight_on && into_join) || exits.len() < 2 {
                    // No join of its own: the paths go on as they are.
                    return (exits, arrivals);
                }
                let (join, out) = self.join(&exits, *writes, base.as_ref(), since, arrivals, reaches);
                (vec![join], out.into_iter().collect())
            }
            Sp::Choice { arms, chosen, join } => {
                let (branch, _) = self.fresh("b");
                let picked = format!("c{chosen}");
                self.nodes.push(format!("{branch} = {{ module = \"Pick\", config = {{ labels = [\"{picked}\"] }} }}"));
                self.link_all(entries, &branch);
                let since = self.changes;
                let mut exits = Vec::new();
                let mut arrivals = Vec::new();
                for (i, arm) in arms.iter().enumerate() {
                    let start = [(branch.clone(), Some(format!("c{i}")))];
                    let active = if i == *chosen { input.clone() } else { None };
                    let (e, t) = self.build(arm, &start, active, reaches, join.is_some());
                    exits.extend(e);
                    arrivals.extend(t);
                }
                match join {
                    None => (exits, arrivals),
                    Some(writes) => {
                        let (join, out) = self.join(&exits, *writes, input.as_ref(), since, arrivals, reaches);
                        (vec![join], out.into_iter().collect())
                    }
                }
            }
            Sp::Multi { arms, picked, spawn, writes } => {
                let (multi, _) = self.fresh("m");
                let labels: Vec<String> =
                    picked.iter().enumerate().filter(|(_, p)| **p).map(|(i, _)| format!("\"c{i}\"")).collect();
                self.nodes.push(format!(
                    "{multi} = {{ module = \"MultiPick\", spawn = {spawn}, config = {{ labels = [{}] }} }}",
                    labels.join(", ")
                ));
                self.link_all(entries, &multi);
                let since = self.changes;
                let mut exits = Vec::new();
                let mut arrivals = Vec::new();
                for (i, arm) in arms.iter().enumerate() {
                    let start = [(multi.clone(), Some(format!("c{i}")))];
                    let active = if picked[i] { input.clone() } else { None };
                    let (e, t) = self.build(arm, &start, active, reaches, true);
                    exits.extend(e);
                    arrivals.extend(t);
                }
                let (join, out) = self.join(&exits, *writes, input.as_ref(), since, arrivals, reaches);
                (vec![join], out.into_iter().collect())
            }
        }
    }
}

/// The plan text, and what the model expects: `Ok(reply body)` or `Err(())`.
fn plan_and_expectation(sp: &Sp, drop: bool) -> (String, Result<String, ()>) {
    let mut b = Builder { drop_conflicts: drop, ..Builder::default() };
    let start = Token {
        keys: [
            Val { contents: Some(vec![0]), change: 0 },
            Val { contents: Some(vec![0]), change: 0 },
            Val { contents: None, change: 0 },
            Val { contents: None, change: 0 },
        ],
    };
    let (exits, tokens) = b.build(sp, &[("decode".to_owned(), None)], Some(start), true, false);
    for e in &exits {
        b.link(e, "encode", None);
    }
    let text = format!(
        "[plans.p]\nroot = \"decode\"\nterminal = \"error\"\ntime_budget_ms = 10000\non_conflict = \"{}\"\nlinks = [{}]\n\
         [plans.p.nodes]\ndecode = {{ module = \"Start\" }}\nencode = {{ module = \"Dump\" }}\nerror = {{ module = \"Fail\" }}\n{}\n",
        if drop { "drop" } else { "error" },
        b.links.join(", "),
        b.nodes.join("\n")
    );
    let expected = match (b.failed, tokens.first()) {
        (false, Some(t)) => Ok(t.show()),
        _ => Err(()),
    };
    (text, expected)
}

fn check(text: &str, expected: &Result<String, ()>, threads: usize) -> Result<(), TestCaseError> {
    let plans = PlansFile::from_toml_str(text).unwrap();
    let engine = match Engine::new(registry(), &plans) {
        Ok(e) => e,
        Err(d) => return Err(TestCaseError::fail(format!("the plan was rejected: {d}\n{text}"))),
    };
    let rt = if threads == 0 {
        tokio::runtime::Builder::new_current_thread().enable_time().start_paused(true).build().unwrap()
    } else {
        tokio::runtime::Builder::new_multi_thread().worker_threads(threads).enable_time().build().unwrap()
    };
    let reply = rt.block_on(engine.call("p", Request::in_process(""))).unwrap();
    let body = String::from_utf8_lossy(&reply.body).into_owned();
    match expected {
        Ok(want) => {
            prop_assert_eq!(reply.status, Status::Ok, "model: {}\nengine: {}\n{}", want, body, text);
            prop_assert_eq!(&body, want, "\n{}", text);
        }
        Err(()) => prop_assert!(matches!(reply.status, Status::Error(_)), "model: error\nengine: {}\n{}", body, text),
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: std::env::var("SEMANTICS_CASES").ok().and_then(|v| v.parse().ok()).unwrap_or(400),
        ..ProptestConfig::default()
    })]

    #[test]
    fn the_engine_matches_the_model(sp in shape(), drop in any::<bool>()) {
        let (text, expected) = plan_and_expectation(&sp, drop);
        check(&text, &expected, 0)?;
        check(&text, &expected, 4)?;
    }
}
