//! The plan rules against brute force. Random plan graphs (any mix of forks,
//! branches, multibranches, joins, and nodes that write, read or remove two
//! keys) are compiled, and every way the branches and multibranches can
//! choose is simulated exactly. Two rules are checked:
//!
//! - **where paths meet:** a node that isn't a join is rejected for having
//!   two incoming links that can both carry a path exactly when, under some
//!   choice, two paths really arrive at it;
//! - **the data check:** a plan whose nodes it accepts never runs an `in`
//!   read on a missing key, under any choice; and it rejects no read that is
//!   never missing (under `on_conflict = "drop"`, but for a few plans: see
//!   the bound below).
//!
//! Switches for tuning the generator: `RULES_CASES` (default 20,000),
//! `RULES_WHY` prints why generated plans were rejected, `RULES_SHOW_STRICT`
//! prints each over-strict rejection, `RULES_COUNT_STRICT` lifts the bound on
//! them, to measure their rate.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use forkline_core::{
    Branch, Build, BuildError, Ctx, Decode, Empty, Encode, Join, JoinStep, Module, MultiBranch, NoConfig, NodeError,
    PartialJoin, PlanError, Registry, Reply, Terminal,
};
use forkline_macros::interface;
use forkline_plan::{OnConflict, PlansFile, compile_all};
use proptest::prelude::*;

// One module per effect, since a contract is fixed per type.
macro_rules! step {
    ($name:ident, $io:ident { $($access:ident $key:ident),* }) => {
        interface! {
            #[forkline(crate = forkline_core)]
            pub struct $io { $($access $key: u32),* }
        }
        struct $name;
        impl Build for $name {
            type Config = NoConfig;
            fn build(_: NoConfig) -> Result<Self, BuildError> {
                Ok(Self)
            }
        }
        impl Module for $name {
            type Io<'a> = $io<'a>;
            async fn call(&self, _: &Ctx, _: $io<'_>) -> Result<(), NodeError> {
                Ok(())
            }
        }
    };
}
step!(W0, W0Io { engraved k0 });
step!(W1, W1Io { engraved k1 });
step!(R0, R0Io { read k0 });
step!(R1, R1Io { read k1 });
step!(X0, X0Io { erased k0 });
step!(N, NIo {});

interface! {
    #[forkline(crate = forkline_core)]
    pub struct JoinW1Io { engraved k1: u32 }
}

struct Dec;
impl Build for Dec {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
interface! {
    #[forkline(crate = forkline_core)]
    pub struct DecIo { engraved k0: u32 }
}
impl Decode for Dec {
    type Io<'a> = DecIo<'a>;
    fn decode(&self, _: &Ctx, _: &Bytes, _: DecIo<'_>) -> Result<(), NodeError> {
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
    type Io<'a> = Empty<'a>;
    fn choose(&self, _: &Ctx, _: Empty<'_>) -> Result<&'static str, NodeError> {
        Ok("l0")
    }
}
struct Some2;
impl Build for Some2 {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl MultiBranch for Some2 {
    type Io<'a> = Empty<'a>;
    fn choose(&self, _: &Ctx, _: Empty<'_>) -> Result<Vec<&'static str>, NodeError> {
        Ok(vec![])
    }
}
struct J;
impl Build for J {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Join for J {
    type Io<'a> = Empty<'a>;
    fn on_path(&self, _: &Ctx, _: &Empty<'_>, _: Empty<'_>) -> Result<(), NodeError> {
        Ok(())
    }
}
struct JW1;
impl Build for JW1 {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Join for JW1 {
    type Io<'a> = JoinW1Io<'a>;
    fn on_path(&self, _: &Ctx, _: &JoinW1Io<'_>, _: JoinW1Io<'_>) -> Result<(), NodeError> {
        Ok(())
    }
}
interface! {
    #[forkline(crate = forkline_core)]
    pub struct JoinR0Io { read k0: u32 }
}
/// Reads `k0` in `on_path`.
struct JR0;
impl Build for JR0 {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Join for JR0 {
    type Io<'a> = JoinR0Io<'a>;
    fn on_path(&self, _: &Ctx, _: &JoinR0Io<'_>, _: JoinR0Io<'_>) -> Result<(), NodeError> {
        Ok(())
    }
}
/// May continue before every path arrives.
struct JE;
impl Build for JE {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl PartialJoin for JE {
    type Io<'a> = Empty<'a>;
    fn on_path(&self, _: &Ctx, _: &Empty<'_>, _: Empty<'_>) -> Result<JoinStep, NodeError> {
        Ok(JoinStep::Done)
    }
}
struct E;
impl Build for E {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
interface! {
    #[forkline(crate = forkline_core)]
    pub struct EIo { read k0: Option<u32> }
}
impl Encode for E {
    type Io<'a> = EIo<'a>;
    fn encode(&self, _: &Ctx, _: EIo<'_>) -> Result<Reply, NodeError> {
        Ok(Reply::ok(""))
    }
}
struct T;
impl Build for T {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Terminal for T {
    type Io<'a> = Empty<'a>;
    fn respond(&self, _: &Ctx, _: Empty<'_>, e: &PlanError) -> Result<Reply, NodeError> {
        Ok(Reply::error(e.kind, e.message.clone()))
    }
}

fn registry() -> Registry {
    Registry::builder()
        .decode::<Dec>("Dec")
        .module::<W0>("W0")
        .module::<W1>("W1")
        .module::<R0>("R0")
        .module::<R1>("R1")
        .module::<X0>("X0")
        .module::<N>("N")
        .branch::<Pick>("Pick")
        .multi_branch::<Some2>("Some")
        .join::<J>("J")
        .join::<JW1>("JW1")
        .join::<JR0>("JR0")
        .partial_join::<JE>("JE")
        .encode::<E>("E")
        .terminal::<T>("T")
        .build()
        .unwrap()
}

/// What a node is in a generated graph.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Decode,
    Step(&'static str),
    Branch,
    Multi,
    Join(&'static str),
    Encode,
}

impl Kind {
    fn module(self) -> &'static str {
        match self {
            Kind::Decode => "Dec",
            Kind::Step(m) | Kind::Join(m) => m,
            Kind::Branch => "Pick",
            Kind::Multi => "Some",
            Kind::Encode => "E",
        }
    }
    fn is_join(self) -> bool {
        matches!(self, Kind::Join(_))
    }
    /// Effects on (k0, k1): `Some(true)` writes, `Some(false)` removes.
    fn effects(self) -> [Option<bool>; 2] {
        match self {
            Kind::Decode | Kind::Step("W0") => [Some(true), None],
            Kind::Step("W1") | Kind::Join("JW1") => [None, Some(true)],
            Kind::Step("X0") => [Some(false), None],
            _ => [None, None],
        }
    }
    fn reads(self) -> [bool; 2] {
        match self {
            Kind::Step("R0") | Kind::Join("JR0") => [true, false],
            Kind::Step("R1") => [false, true],
            _ => [false, false],
        }
    }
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

    fn text(&self) -> String {
        let mut links = Vec::new();
        for (c, ps) in self.parents.iter().enumerate() {
            for &p in ps {
                let label = match self.kinds[p] {
                    Kind::Branch | Kind::Multi => {
                        let i = self.children(p).iter().position(|&x| x == c).unwrap();
                        format!(" : l{i}")
                    }
                    _ => String::new(),
                };
                links.push(format!("\"n{p} -> n{c}{label}\""));
            }
        }
        let mut nodes: Vec<String> =
            self.kinds.iter().enumerate().map(|(i, k)| format!("n{i} = {{ module = \"{}\" }}", k.module())).collect();
        nodes.push("err = { module = \"T\" }".into());
        format!(
            "[plans.p]\nroot = \"n0\"\nterminal = \"err\"\non_conflict = \"{}\"\nlinks = [{}]\n[plans.p.nodes]\n{}\n",
            if self.drop { "drop" } else { "error" },
            links.join(", "),
            nodes.join("\n")
        )
    }

    /// Immediate dominators, for this DAG whose nodes come in topological order.
    fn idom(&self) -> Vec<Option<usize>> {
        let n = self.kinds.len();
        let mut idom: Vec<Option<usize>> = vec![None; n];
        let chain = |idom: &Vec<Option<usize>>, mut x: usize| {
            let mut c = vec![x];
            while let Some(d) = idom[x] {
                c.push(d);
                x = d;
            }
            c
        };
        for v in 1..n {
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
}

fn graph() -> impl Strategy<Value = Graph> {
    (4usize..13, any::<bool>()).prop_flat_map(|(n, drop)| {
        let kind = prop_oneof![
            3 => prop_oneof![Just("W0"), Just("W1"), Just("R0"), Just("R1"), Just("X0"), Just("N")].prop_map(Kind::Step),
            1 => Just(Kind::Branch),
            1 => Just(Kind::Multi),
            2 => prop_oneof![3 => Just("J"), 2 => Just("JW1"), 1 => Just("JR0"), 1 => Just("JE")].prop_map(Kind::Join),
        ];
        let middle = proptest::collection::vec(kind, n - 2);
        let parents = proptest::collection::vec(
            (any::<proptest::sample::Index>(), any::<proptest::sample::Index>(), any::<bool>(), proptest::bool::weighted(0.75)),
            n,
        );
        (middle, parents, proptest::bool::weighted(0.75), any::<bool>(), any::<bool>()).prop_map(move |(middle, picks, repair, probes, near)| {
            let mut kinds = vec![Kind::Decode];
            kinds.extend(middle);
            kinds.push(Kind::Encode);
            let mut parents = vec![Vec::new()];
            // Half the plans link mostly to recent nodes, for long chains and
            // deep nesting; the others anywhere earlier.
            let pick = |i: proptest::sample::Index, v: usize| {
                if near { v - 1 - i.index(v.min(3)) } else { i.index(v) }
            };
            for (v, &(a, b, two, _)) in picks.iter().enumerate().skip(1) {
                let mut ps = vec![pick(a, v)];
                if two {
                    let q = pick(b, v);
                    if q != ps[0] {
                        ps.push(q);
                    }
                }
                ps.sort_unstable();
                parents.push(ps);
            }
            let mut g = Graph { kinds, parents, drop };
            if repair {
                // Mostly valid shapes, so the data check gets to run: most
                // nodes with two incoming links are joins, a join needs two,
                // and a branch needs somewhere to go.
                for (v, &(_, _, _, make_join)) in picks.iter().enumerate().skip(1).take(n - 2) {
                    let ps = g.parents[v].len();
                    let kids = g.children(v).len();
                    g.kinds[v] = match g.kinds[v] {
                        Kind::Join(_) if ps < 2 => Kind::Step("N"),
                        Kind::Branch | Kind::Multi if kids == 0 => Kind::Step("N"),
                        Kind::Step(m) if ps >= 2 && make_join => Kind::Join(if m == "W1" { "JW1" } else { "J" }),
                        k => k,
                    };
                }
                g.parents[n - 1].truncate(1);
            }
            if probes {
                // A reader of each key under every node that isn't a branch
                // or the encode node: an extra leaf asking whether the key is
                // guaranteed right there. Leaves never meet anything again.
                for v in 0..n - 1 {
                    if matches!(g.kinds[v], Kind::Branch | Kind::Multi) {
                        continue;
                    }
                    for reader in ["R0", "R1"] {
                        g.kinds.push(Kind::Step(reader));
                        g.parents.push(vec![v]);
                    }
                }
            }
            g
        })
    })
}

/// A path's map: for each key, present or not, and the change that set it.
#[derive(Clone, Debug)]
struct Token {
    keys: [(bool, u64); 2],
}

/// What happens under one choice of every branch and multibranch.
#[derive(Default, Debug)]
struct Outcome {
    /// Non-join nodes where two paths arrived.
    concurrent: BTreeSet<usize>,
    /// (node, key) where an `in` read ran on a missing key.
    missing: BTreeSet<(usize, usize)>,
    /// (node, key) where an `in` read ran with the key present.
    present: BTreeSet<(usize, usize)>,
    /// A join hit a conflict under `on_conflict = "error"`: the request
    /// fails, so reads after it may never run.
    failed: bool,
    /// The choices describe no real run (a join done early on links that
    /// sent nothing).
    impossible: bool,
}

fn simulate(g: &Graph, choice: &BTreeMap<usize, Vec<usize>>, idom: &[Option<usize>]) -> Outcome {
    let n = g.kinds.len();
    let mut out = Outcome::default();
    let mut outputs: Vec<Vec<Token>> = vec![Vec::new(); n];
    let mut since = vec![0u64; n];
    let mut seq = 0u64;
    let sends = |p: usize, c: usize| -> bool {
        match g.kinds[p] {
            Kind::Branch | Kind::Multi => choice[&p].contains(&c),
            _ => true,
        }
    };
    for v in 0..n {
        let mut arrivals: Vec<Token> = Vec::new();
        if v == 0 {
            arrivals.push(Token { keys: [(false, 0), (false, 0)] });
        }
        let mut links_used = 0;
        let senders: Vec<usize> =
            g.parents[v].iter().copied().filter(|&p| sends(p, v) && !outputs[p].is_empty()).collect();
        // A join that may be done early continues on some of the paths that
        // arrive: the ones `choice` names.
        let early = g.kinds[v] == Kind::Join("JE");
        for &p in &senders {
            if !early || choice[&v].contains(&p) {
                links_used += 1;
                arrivals.extend(outputs[p].iter().cloned());
            }
        }
        if early && arrivals.is_empty() && !senders.is_empty() {
            // The chosen links sent nothing: not a run that can happen.
            out.impossible = true;
            return out;
        }
        if arrivals.is_empty() {
            continue;
        }
        let kind = g.kinds[v];
        let mut results = Vec::new();
        if kind.is_join() {
            let Some(owner) = idom[v] else { continue };
            let Some(base) = outputs[owner].first().cloned() else { continue };
            // A join's own reads, in `on_path`: each path's map, and `merged`,
            // which is still the map where the paths parted.
            for (key, reads) in kind.reads().into_iter().enumerate() {
                if reads {
                    for a in &arrivals {
                        let seen = a.keys[key].0 && base.keys[key].0;
                        if seen {
                            out.present.insert((v, key))
                        } else {
                            out.missing.insert((v, key))
                        };
                    }
                }
            }
            let mut merged = base;
            let written = kind.effects().map(|e| e.is_some());
            for key in 0..2 {
                if written[key] {
                    seq += 1;
                    merged.keys[key] = (true, seq);
                    continue;
                }
                let changed: Vec<(bool, u64)> =
                    arrivals.iter().map(|a| a.keys[key]).filter(|(_, c)| *c > since[owner]).collect();
                let Some(&first) = changed.first() else { continue };
                if changed.iter().all(|c| c.1 == first.1) || changed.iter().all(|c| !c.0) {
                    merged.keys[key] = first;
                } else {
                    // Dropped; under "error" the request fails here, but the
                    // shape is still followed for the meeting rule.
                    out.failed |= !g.drop;
                    seq += 1;
                    merged.keys[key] = (false, seq);
                }
            }
            results.push(merged);
        } else {
            // Paths through two different links; a second path through one
            // link only follows an earlier meeting point, already counted.
            if links_used >= 2 {
                out.concurrent.insert(v);
            }
            for mut t in arrivals {
                for (key, reads) in kind.reads().into_iter().enumerate() {
                    if reads {
                        if t.keys[key].0 {
                            out.present.insert((v, key))
                        } else {
                            out.missing.insert((v, key))
                        };
                    }
                }
                for (key, effect) in kind.effects().into_iter().enumerate() {
                    if let Some(write) = effect {
                        seq += 1;
                        t.keys[key] = (write, seq);
                    }
                }
                results.push(t);
            }
        }
        since[v] = seq;
        outputs[v] = results;
    }
    out
}

/// Every choice of every branch (one child) and multibranch (any set).
fn choices(g: &Graph) -> Vec<BTreeMap<usize, Vec<usize>>> {
    let mut all = vec![BTreeMap::new()];
    for v in 0..g.kinds.len() {
        let kids = g.children(v);
        let options: Vec<Vec<usize>> = match g.kinds[v] {
            Kind::Branch => kids.iter().map(|&k| vec![k]).collect(),
            Kind::Multi => (0..1u32 << kids.len())
                .map(|mask| kids.iter().enumerate().filter(|(i, _)| mask & (1 << i) != 0).map(|(_, &k)| k).collect())
                .collect(),
            // Which incoming links' paths arrive before it is done: any
            // non-empty set.
            Kind::Join("JE") => {
                let ps = &g.parents[v];
                (1..1u32 << ps.len())
                    .map(|mask| ps.iter().enumerate().filter(|(i, _)| mask & (1 << i) != 0).map(|(_, &p)| p).collect())
                    .collect()
            }
            _ => continue,
        };
        if options.is_empty() {
            continue;
        }
        all = all
            .into_iter()
            .flat_map(|c| {
                options.iter().map(move |o| {
                    let mut c = c.clone();
                    c.insert(v, o.clone());
                    c
                })
            })
            .collect();
    }
    all
}

fn node_index(message: &str) -> Option<usize> {
    let rest = message.split("node `n").nth(1)?;
    rest.split('`').next()?.parse().ok()
}

static CHECKED: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
static STRICT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

proptest! {
    #![proptest_config(ProptestConfig {
        cases: std::env::var("RULES_CASES").ok().and_then(|v| v.parse().ok()).unwrap_or(20_000),
        ..ProptestConfig::default()
    })]

    #[test]
    fn the_plan_rules_match_brute_force(g in graph()) {
        let text = g.text();
        let file = PlansFile::from_toml_str(&text).unwrap();
        let errors: Vec<String> = match compile_all(&file, &registry()) {
            Ok(_) => Vec::new(),
            Err(d) => d.0.iter().map(ToString::to_string).collect(),
        };
        let idom = g.idom();
        let outcomes: Vec<Outcome> =
            choices(&g).iter().map(|c| simulate(&g, c, &idom)).filter(|o| !o.impossible).collect();

        // Where paths meet: rejected exactly where two can arrive.
        let flagged: BTreeSet<usize> = errors
            .iter()
            .filter(|m| m.contains("can both arrive in one request"))
            .filter_map(|m| node_index(m))
            .collect();
        let concurrent: BTreeSet<usize> = outcomes.iter().flat_map(|o| o.concurrent.iter().copied()).collect();
        prop_assert_eq!(&flagged, &concurrent, "meeting rule vs brute force\n{}\n{:?}", text, errors);

        // The data check runs only once the shape is valid. Its messages,
        // and only its, say which key a node reads.
        let data_error = |m: &String| m.contains(": reads `");
        let shape_ok = errors.iter().all(data_error);
        if std::env::var_os("RULES_WHY").is_some() {
            for m in errors.iter().filter(|m| !data_error(m)) {
                let m = m.split(": ").nth(1).unwrap_or(m);
                let m: String = m.chars().filter(|c| !c.is_ascii_digit()).collect();
                println!("WHY {}", m.split(',').next().unwrap_or(&m));
            }
        }
        if shape_ok {
            CHECKED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let rejected: BTreeSet<(usize, usize)> = errors
                .iter()
                .filter_map(|m| {
                    let key = if m.contains("reads `k0`") { 0 } else if m.contains("reads `k1`") { 1 } else { return None };
                    Some((node_index(m)?, key))
                })
                .collect();
            let missing: BTreeSet<(usize, usize)> =
                outcomes.iter().filter(|o| !o.failed).flat_map(|o| o.missing.iter().copied()).collect();
            let may_miss: BTreeSet<(usize, usize)> = outcomes.iter().flat_map(|o| o.missing.iter().copied()).collect();
            // Sound: every read that can miss its key is rejected.
            prop_assert!(missing.is_subset(&rejected), "accepted a read that can miss its key: {:?}\n{}\n{:?}",
                missing.difference(&rejected).collect::<Vec<_>>(), text, errors);
            // Not over-strict: every rejected read can really miss, or never runs at all.
            let runs: BTreeSet<(usize, usize)> = outcomes.iter().flat_map(|o| o.present.iter().chain(&o.missing).copied()).collect();
            let needless: Vec<_> = rejected.iter().filter(|r| runs.contains(r) && !may_miss.contains(r)).collect();
            // Not over-strict: with `on_conflict = "error"`, never. With
            // "drop", nearly: in a few plans, two paths change a key through
            // different nodes that always hold the same value at the join,
            // and the check, which can't see values, counts a conflict. That
            // is safe. About 1 plan in 700,000 that reaches the data check;
            // the bound fails a change that makes the check noticeably
            // stricter.
            if !needless.is_empty() {
                let drop = text.contains("on_conflict = \"drop\"");
                let strict = if drop { STRICT.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1 } else { 0 };
                let checked = CHECKED.load(std::sync::atomic::Ordering::Relaxed);
                if std::env::var_os("RULES_SHOW_STRICT").is_some() {
                    println!("too strict (drop: {drop}) on {strict} of {checked} plans so far: {needless:?}\n{text}");
                }
                prop_assert!(std::env::var_os("RULES_COUNT_STRICT").is_some() || (drop && strict <= 3 + checked / 200_000),
                    "too strict on a plan; it rejects a read that never misses: {:?}\n{}\n{:?}",
                    needless, text, errors);
            }
        }
    }
}

#[test]
fn on_conflict_is_part_of_the_generated_text() {
    // A guard for the generator: both policies are produced and parse.
    for drop in [false, true] {
        let g = Graph { kinds: vec![Kind::Decode, Kind::Encode], parents: vec![vec![], vec![0]], drop };
        let file = PlansFile::from_toml_str(&g.text()).unwrap();
        let want = if drop { OnConflict::Drop } else { OnConflict::Error };
        assert_eq!(file.plans["p"].on_conflict, want);
    }
}
