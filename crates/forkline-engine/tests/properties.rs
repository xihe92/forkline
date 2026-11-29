//! Property tests: merge rules against a reference model, and scheduling
//! invariants on randomly generated series-parallel plans with branches.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]

use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use bytes::Bytes;
use forkline_core::{
    Branch, Build, BuildError, Ctx, Decode, Empty, Encode, ErrorKind, Join, JoinStep, Module, MultiBranch, NoConfig,
    NodeError, PlanError, Registry, Reply, RequestMap, Status, Terminal,
};
use forkline_engine::merge::merge_paths;
use forkline_engine::{Engine, Request};
use forkline_plan::{OnConflict, PlansFile};
use proptest::collection::vec;
use proptest::prelude::*;
use proptest::test_runner::TestCaseError;
use serde::Deserialize;

// ---------------------------------------------------------------- merge model

#[derive(Clone, Copy, Debug)]
enum Change {
    Keep,
    Set(i64),
    Unset,
}

fn change() -> impl Strategy<Value = Change> {
    prop_oneof![4 => Just(Change::Keep), 2 => (0i64..4).prop_map(Change::Set), 1 => Just(Change::Unset)]
}

fn apply(map: &mut RequestMap, slot: u32, c: Change) {
    match c {
        Change::Keep => {}
        Change::Set(v) => map.set(slot, v),
        Change::Unset => map.unset(slot),
    }
}

fn result_of(base: Option<i64>, c: Change) -> Option<i64> {
    match c {
        Change::Keep => base,
        Change::Set(v) => Some(v),
        Change::Unset => None,
    }
}

type MergeCase = (Vec<Option<i64>>, Vec<Vec<Change>>, Vec<Change>, bool);

fn merge_case() -> impl Strategy<Value = MergeCase> {
    (1usize..8).prop_flat_map(|k| {
        (vec(proptest::option::of(0i64..4), k), vec(vec(change(), k), 1..5), vec(change(), k), any::<bool>())
    })
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 2000, ..ProptestConfig::default() })]

    #[test]
    fn merge_matches_the_reference_model((base, paths, join, drop) in merge_case()) {
        let k = base.len();
        let mut base_map = RequestMap::with_slots(k);
        for (slot, v) in base.iter().enumerate() {
            if let Some(v) = v {
                base_map.set(slot as u32, *v);
            }
        }
        let base_map = base_map.clean_copy();
        let arrivals: Vec<RequestMap> = paths
            .iter()
            .map(|changes| {
                let mut m = base_map.clean_copy();
                for (slot, c) in changes.iter().enumerate() {
                    apply(&mut m, slot as u32, *c);
                }
                m
            })
            .collect();
        let mut merged = base_map.clean_copy();
        for (slot, c) in join.iter().enumerate() {
            apply(&mut merged, slot as u32, *c);
        }
        let policy = if drop { OnConflict::Drop } else { OnConflict::Error };
        let conflicts = merge_paths(&mut merged, &arrivals, policy);

        let mut expected_conflicts = Vec::new();
        for slot in 0..k {
            let s = slot as u32;
            let writers: Vec<Change> =
                paths.iter().map(|p| p[slot]).filter(|c| !matches!(c, Change::Keep)).collect();
            let expected = if !matches!(join[slot], Change::Keep) {
                Some(result_of(base[slot], join[slot]))
            } else {
                match writers.as_slice() {
                    [] => Some(base[slot]),
                    [only] => Some(result_of(base[slot], *only)),
                    // Every path removed it: they agree. (Each `Set` makes a
                    // new value, so two sets always conflict.)
                    many if many.iter().all(|c| matches!(c, Change::Unset)) => Some(None),
                    _ => {
                        expected_conflicts.push(s);
                        drop.then_some(None)
                    }
                }
            };
            if let Some(expected) = expected {
                prop_assert_eq!(merged.get::<i64>(s).copied(), expected, "slot {}", slot);
            }
            let changed = !matches!(join[slot], Change::Keep) || !writers.is_empty();
            if drop || !expected_conflicts.contains(&s) {
                prop_assert_eq!(merged.is_dirty(s), changed, "dirty slot {}", slot);
            }
        }
        prop_assert_eq!(conflicts, expected_conflicts);
    }
}

// ---------------------------------------------------------- scheduling model

static STARTED: LazyLock<Mutex<Vec<u32>>> = LazyLock::new(Default::default);
static FINISHED: LazyLock<Mutex<Vec<u32>>> = LazyLock::new(Default::default);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StepConfig {
    id: u32,
    delay_ms: u64,
    fail: bool,
}

/// Records when it starts and finishes; may sleep or fail.
struct Step(StepConfig);
impl Build for Step {
    type Config = StepConfig;
    fn build(c: StepConfig) -> Result<Self, BuildError> {
        Ok(Self(c))
    }
}
impl Module for Step {
    type Io<'a> = Empty<'a>;
    async fn call(&self, _: &Ctx, _: Empty<'_>) -> Result<(), NodeError> {
        STARTED.lock().unwrap().push(self.0.id);
        tokio::time::sleep(Duration::from_millis(self.0.delay_ms)).await;
        if self.0.fail {
            return Err(NodeError::msg("injected failure"));
        }
        FINISHED.lock().unwrap().push(self.0.id);
        Ok(())
    }
}

struct Start;
impl Build for Start {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Decode for Start {
    type Io<'a> = Empty<'a>;
    fn decode(&self, _: &Ctx, _: &Bytes, _: Empty<'_>) -> Result<(), NodeError> {
        Ok(())
    }
}

struct Done;
impl Build for Done {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Encode for Done {
    type Io<'a> = Empty<'a>;
    fn encode(&self, _: &Ctx, _: Empty<'_>) -> Result<Reply, NodeError> {
        Ok(Reply::ok("done"))
    }
}

struct Wait;
impl Build for Wait {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Join for Wait {
    type Io<'a> = Empty<'a>;
    fn on_path(&self, _: &Ctx, _: &Empty<'_>, _: Empty<'_>) -> Result<JoinStep, NodeError> {
        Ok(JoinStep::Wait)
    }
}

#[derive(Deserialize)]
struct PickConfig {
    label: String,
}
struct Pick(&'static str);
impl Build for Pick {
    type Config = PickConfig;
    fn build(c: PickConfig) -> Result<Self, BuildError> {
        Ok(Self(Box::leak(c.label.into_boxed_str())))
    }
}
impl Branch for Pick {
    type Io<'a> = Empty<'a>;
    fn choose(&self, _: &Ctx, _: Empty<'_>) -> Result<&'static str, NodeError> {
        Ok(self.0)
    }
}

#[derive(Deserialize)]
struct MultiPickConfig {
    labels: Vec<String>,
}
struct MultiPick(Vec<&'static str>);
impl Build for MultiPick {
    type Config = MultiPickConfig;
    fn build(c: MultiPickConfig) -> Result<Self, BuildError> {
        Ok(Self(c.labels.into_iter().map(|l| &*Box::leak(l.into_boxed_str())).collect()))
    }
}
impl MultiBranch for MultiPick {
    type Io<'a> = Empty<'a>;
    fn choose(&self, _: &Ctx, _: Empty<'_>) -> Result<Vec<&'static str>, NodeError> {
        Ok(self.0.clone())
    }
}

struct Fail;
impl Build for Fail {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Terminal for Fail {
    type Io<'a> = Empty<'a>;
    fn respond(&self, _: &Ctx, _: Empty<'_>, e: &PlanError) -> Result<Reply, NodeError> {
        Ok(Reply::error(e.kind, e.message.clone()))
    }
}

fn registry() -> Arc<Registry> {
    Arc::new(
        Registry::builder()
            .decode::<Start>("Start")
            .module::<Step>("Step")
            .encode::<Done>("Done")
            .join::<Wait>("Wait")
            .branch::<Pick>("Pick")
            .multi_branch::<MultiPick>("MultiPick")
            .terminal::<Fail>("Fail")
            .build()
            .unwrap(),
    )
}

/// A series-parallel plan shape with exclusive and multiple choices. `spawn`
/// marks forks and multibranches whose paths run on their own tasks.
#[derive(Clone, Debug)]
enum Sp {
    Leaf {
        delay: u64,
        fail: bool,
    },
    Seq(Box<Sp>, Box<Sp>),
    Par(Vec<Sp>, bool),
    /// Options, the one the branch picks, and whether a join follows (if
    /// not, the arms meet at whatever comes next).
    Choice(Vec<Sp>, usize, bool),
    /// Options and which of them the multibranch picks (at least one).
    Multi(Vec<Sp>, Vec<bool>, bool),
}

fn shape() -> impl Strategy<Value = Sp> {
    let leaf = (0u64..6, proptest::bool::weighted(0.04)).prop_map(|(delay, fail)| Sp::Leaf { delay, fail });
    leaf.prop_recursive(4, 32, 3, |inner| {
        prop_oneof![
            (inner.clone(), inner.clone()).prop_map(|(a, b)| Sp::Seq(Box::new(a), Box::new(b))),
            (vec(inner.clone(), 2..=3), any::<bool>()).prop_map(|(v, spawn)| Sp::Par(v, spawn)),
            (vec(inner.clone(), 2..=3), any::<proptest::sample::Index>(), any::<bool>()).prop_map(|(v, i, join)| {
                let chosen = i.index(v.len());
                Sp::Choice(v, chosen, join)
            }),
            (vec(inner, 2..=3), vec(any::<bool>(), 3), any::<bool>()).prop_map(|(v, mut picked, spawn)| {
                picked.truncate(v.len());
                if !picked.contains(&true) {
                    picked[0] = true;
                }
                Sp::Multi(v, picked, spawn)
            }),
        ]
    })
}

#[derive(Default)]
struct Builder {
    links: Vec<String>,
    nodes: Vec<String>,
    next: u32,
    /// Step ids that must run, and whether a failure is on an active path.
    expected: Vec<u32>,
    fails: bool,
}

impl Builder {
    fn link(&mut self, from: &str, to: &str, label: Option<&str>) {
        match label {
            Some(l) => self.links.push(format!("\"{from} -> {to} : {l}\"")),
            None => self.links.push(format!("\"{from} -> {to}\"")),
        }
    }

    fn step(&mut self, delay: u64, fail: bool, active: bool) -> String {
        self.step_spawning(delay, fail, active, false)
    }

    fn step_spawning(&mut self, delay: u64, fail: bool, active: bool, spawn: bool) -> String {
        let id = self.next;
        self.next += 1;
        let name = format!("s{id}");
        self.nodes.push(format!(
            "{name} = {{ module = \"Step\", config = {{ id = {id}, delay_ms = {delay}, fail = {fail} }}, spawn = {spawn} }}"
        ));
        if active {
            self.expected.push(id);
            self.fails |= fail;
        }
        name
    }

    fn fresh(&mut self, prefix: &str) -> String {
        self.next += 1;
        format!("{prefix}{}", self.next)
    }

    /// Link every entry to `to`.
    fn link_all(&mut self, entries: &[(String, Option<String>)], to: &str) {
        for (from, label) in entries {
            self.link(from, to, label.as_deref());
        }
    }

    /// A join after `exits`; returns it as the one exit.
    fn join(&mut self, exits: Vec<String>) -> Vec<String> {
        let join = self.fresh("j");
        self.nodes.push(format!("{join} = {{ module = \"Wait\" }}"));
        for exit in exits {
            self.link(&exit, &join, None);
        }
        vec![join]
    }

    /// Add `sp` after `entries` (node and the label of the link from it);
    /// return the exit nodes: one, or several when a branch's arms meet
    /// later with no join.
    fn build(&mut self, sp: &Sp, entries: &[(String, Option<String>)], active: bool) -> Vec<String> {
        match sp {
            Sp::Leaf { delay, fail } => {
                let name = self.step(*delay, *fail, active);
                self.link_all(entries, &name);
                vec![name]
            }
            Sp::Seq(a, b) => {
                let mid: Vec<(String, Option<String>)> =
                    self.build(a, entries, active).into_iter().map(|e| (e, None)).collect();
                self.build(b, &mid, active)
            }
            Sp::Par(parts, spawn) => {
                let fork = self.step_spawning(0, false, active, *spawn);
                self.link_all(entries, &fork);
                let start = [(fork.clone(), None)];
                let exits: Vec<String> = parts.iter().flat_map(|p| self.build(p, &start, active)).collect();
                self.join(exits)
            }
            Sp::Choice(options, chosen, join) => {
                let branch = self.fresh("b");
                let picked = format!("c{chosen}");
                self.nodes.push(format!("{branch} = {{ module = \"Pick\", config = {{ label = \"{picked}\" }} }}"));
                self.link_all(entries, &branch);
                let exits: Vec<String> = options
                    .iter()
                    .enumerate()
                    .flat_map(|(i, o)| {
                        let start = [(branch.clone(), Some(format!("c{i}")))];
                        self.build(o, &start, active && i == *chosen)
                    })
                    .collect();
                if *join { self.join(exits) } else { exits }
            }
            Sp::Multi(options, picked, spawn) => {
                let multi = self.fresh("m");
                let labels: Vec<String> =
                    picked.iter().enumerate().filter(|(_, p)| **p).map(|(i, _)| format!("\"c{i}\"")).collect();
                self.nodes.push(format!(
                    "{multi} = {{ module = \"MultiPick\", config = {{ labels = [{}] }}, spawn = {spawn} }}",
                    labels.join(", ")
                ));
                self.link_all(entries, &multi);
                let exits: Vec<String> = options
                    .iter()
                    .enumerate()
                    .flat_map(|(i, o)| {
                        let start = [(multi.clone(), Some(format!("c{i}")))];
                        self.build(o, &start, active && picked[i])
                    })
                    .collect();
                self.join(exits)
            }
        }
    }
}

fn plan_text(sp: &Sp) -> (String, Vec<u32>, bool) {
    let mut b = Builder::default();
    for exit in b.build(sp, &[("decode".to_owned(), None)], true) {
        b.link(&exit, "encode", None);
    }
    let text = format!(
        "[plans.p]\nroot = \"decode\"\nterminal = \"error\"\ntime_budget_ms = 10000\nlinks = [{}]\n[plans.p.nodes]\n\
         decode = {{ module = \"Start\" }}\nencode = {{ module = \"Done\" }}\nerror = {{ module = \"Fail\" }}\n{}\n",
        b.links.join(", "),
        b.nodes.join("\n")
    );
    let mut expected = b.expected;
    expected.sort_unstable();
    (text, expected, b.fails)
}

/// Runs one generated plan and checks the scheduling invariants. `threads`
/// is 0 for a current-thread runtime on a paused clock, otherwise the number
/// of worker threads of a multi-threaded runtime on the real clock, where
/// spawned paths really run at the same moment.
fn check_scheduling(text: &str, expected: &[u32], fails: bool, threads: usize) -> Result<(), TestCaseError> {
    let plans = PlansFile::from_toml_str(text).unwrap();
    let engine = match Engine::new(registry(), &plans) {
        Ok(e) => e,
        Err(d) => panic!("generated plan rejected: {d}\n{text}"),
    };
    let rt = if threads == 0 {
        tokio::runtime::Builder::new_current_thread().enable_time().start_paused(true).build().unwrap()
    } else {
        tokio::runtime::Builder::new_multi_thread().worker_threads(threads).enable_time().build().unwrap()
    };
    STARTED.lock().unwrap().clear();
    FINISHED.lock().unwrap().clear();

    let reply = rt.block_on(async { engine.call("p", Request::in_process("")).await }).unwrap();
    let started_at_reply = STARTED.lock().unwrap().clone();
    // Wait for every task the request started to end (at most 60 s).
    rt.block_on(async {
        let until = tokio::time::Instant::now() + Duration::from_secs(60);
        while tokio::runtime::Handle::current().metrics().num_alive_tasks() > 0 && tokio::time::Instant::now() < until {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    });
    prop_assert_eq!(rt.metrics().num_alive_tasks(), 0, "a task outlived its request\n{}", text);
    let started = STARTED.lock().unwrap().clone();
    let mut finished = FINISHED.lock().unwrap().clone();
    finished.sort_unstable();

    let mut unique = started.clone();
    unique.sort_unstable();
    unique.dedup();
    prop_assert_eq!(unique.len(), started.len(), "a node ran twice: {:?}\n{}", started, text);
    prop_assert!(started.iter().all(|id| expected.contains(id)), "an unchosen node ran\n{}", text);
    prop_assert_eq!(&started_at_reply, &started, "a node started after the reply\n{}", text);

    if fails {
        prop_assert_eq!(reply.status, Status::Error(ErrorKind::Module), "\n{}", text);
    } else {
        prop_assert_eq!(reply.status, Status::Ok, "{:?}\n{}", reply.body, text);
        prop_assert_eq!(finished, expected, "\n{}", text);
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 300, ..ProptestConfig::default() })]

    /// Without failures every node on an active path runs exactly once and no
    /// node on an unchosen branch runs. With a failure the request fails, no
    /// node runs twice, and nothing starts after the reply. The same holds
    /// with paths on their own tasks (`spawn = true`), run truly in parallel.
    #[test]
    fn scheduling_invariants(sp in shape()) {
        let (text, expected, fails) = plan_text(&sp);
        check_scheduling(&text, &expected, fails, 0)?;
        check_scheduling(&text, &expected, fails, 4)?;
    }
}
