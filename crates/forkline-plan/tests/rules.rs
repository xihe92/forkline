//! The plan rules against brute force. Random plan graphs (any mix of forks,
//! branches, multibranches, joins, and nodes that engrave, write tentatively,
//! erase or read two keys) are compiled, and every way the branches and
//! multibranches can choose, every set of paths a partial join can continue
//! with, and every tentative write happening or not, is simulated exactly.
//! Three rules are checked:
//!
//! - **where paths meet:** a node that isn't a join is rejected for having
//!   two incoming links that can both carry a path exactly when, under some
//!   choice, two paths really arrive at it;
//! - **written once:** a key is rejected for being engraved and then written
//!   again, or merged with another write, exactly when that happens under
//!   some choice, and every pair of writes that clashes is named;
//! - **the data check:** in a plan that passes the rules above, a required
//!   read the check accepts never runs on a missing key, under any choice;
//!   and it rejects no read that is never missing.
//!
//! A second test draws larger plans, with joins fed by three links.
//!
//! Called plans: in every generated plan, some steps that engrave or read
//! one key are swapped for `call` nodes into one-node called plans that do
//! the same (a plan whose output is the key, or whose input is). A call node
//! counts as reading what it passes and engraving what it receives, so the
//! checks' verdict must be the same, message for message, as for the plan
//! with each called plan inlined: the original.
//!
//! Switches for tuning the generator: `RULES_CASES` (default 20,000),
//! `RULES_WIDE_CASES` for the larger plans (default 2,000),
//! `RULES_WHY` prints why generated plans were rejected, `RULES_SHOW_STRICT`
//! prints each over-strict rejection, `RULES_COUNT_STRICT` counts them
//! instead of failing, to measure their rate, and `RULES_STATS` prints, for
//! each plan that reaches the checks, how many keys and reads they judged.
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
step!(E0, E0Io { engraved k0 });
step!(E1, E1Io { engraved k1 });
step!(T0, T0Io { tentative k0 });
step!(T1, T1Io { tentative k1 });
step!(X0, X0Io { erased k0 });
step!(X1, X1Io { erased k1 });
step!(R0, R0Io { read k0 });
step!(R1, R1Io { read k1 });
step!(N, NIo {});

interface! {
    #[forkline(crate = forkline_core)]
    pub struct JoinE1Io { engraved k1: u32 }
}
interface! {
    #[forkline(crate = forkline_core)]
    pub struct JoinT0Io { tentative k0: u32 }
}

struct Dec;
impl Build for Dec {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Decode for Dec {
    type Io<'a> = Empty<'a>;
    fn decode(&self, _: &Ctx, _: &Bytes, _: Empty<'_>) -> Result<(), NodeError> {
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
/// Engraves `k1` in `merged`.
struct JE1;
impl Build for JE1 {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Join for JE1 {
    type Io<'a> = JoinE1Io<'a>;
    fn on_path(&self, _: &Ctx, _: &JoinE1Io<'_>, _: JoinE1Io<'_>) -> Result<(), NodeError> {
        Ok(())
    }
}
/// May write `k0` in `merged`.
struct JT0;
impl Build for JT0 {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Join for JT0 {
    type Io<'a> = JoinT0Io<'a>;
    fn on_path(&self, _: &Ctx, _: &JoinT0Io<'_>, _: JoinT0Io<'_>) -> Result<(), NodeError> {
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
interface! {
    #[forkline(crate = forkline_core)]
    pub struct JoinE0Io { engraved k0: u32 }
}
interface! {
    #[forkline(crate = forkline_core)]
    pub struct JoinX1Io { erased k1: u32 }
}
/// Erases `k1` in `merged`.
struct JX1;
impl Build for JX1 {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Join for JX1 {
    type Io<'a> = JoinX1Io<'a>;
    fn on_path(&self, _: &Ctx, _: &JoinX1Io<'_>, _: JoinX1Io<'_>) -> Result<(), NodeError> {
        Ok(())
    }
}
/// May continue before every path arrives, and engraves `k0` in `merged`.
struct JPE0;
impl Build for JPE0 {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl PartialJoin for JPE0 {
    type Io<'a> = JoinE0Io<'a>;
    fn on_path(&self, _: &Ctx, _: &JoinE0Io<'_>, _: JoinE0Io<'_>) -> Result<JoinStep, NodeError> {
        Ok(JoinStep::Done)
    }
}
/// May continue before every path arrives.
struct JP;
impl Build for JP {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl PartialJoin for JP {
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
        .module::<E0>("E0")
        .module::<E1>("E1")
        .module::<T0>("T0")
        .module::<T1>("T1")
        .module::<X0>("X0")
        .module::<X1>("X1")
        .module::<R0>("R0")
        .module::<R1>("R1")
        .module::<N>("N")
        .branch::<Pick>("Pick")
        .multi_branch::<Some2>("Some")
        .join::<J>("J")
        .join::<JE1>("JE1")
        .join::<JT0>("JT0")
        .join::<JR0>("JR0")
        .join::<JX1>("JX1")
        .partial_join::<JP>("JP")
        .partial_join::<JPE0>("JPE0")
        .encode::<E>("E")
        .terminal::<T>("T")
        .build()
        .unwrap()
}

/// What a node does to a key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Effect {
    /// Writes it for sure; nothing may write it again.
    Engrave,
    /// Writes it, or leaves it alone.
    Tentative,
    /// Erases it.
    Erase,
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
    /// Effects on (k0, k1).
    fn effects(self) -> [Option<Effect>; 2] {
        match self {
            Kind::Step("E0") | Kind::Join("JPE0") => [Some(Effect::Engrave), None],
            Kind::Step("E1") | Kind::Join("JE1") => [None, Some(Effect::Engrave)],
            Kind::Step("T0") | Kind::Join("JT0") => [Some(Effect::Tentative), None],
            Kind::Step("T1") => [None, Some(Effect::Tentative)],
            Kind::Step("X0") => [Some(Effect::Erase), None],
            Kind::Step("X1") | Kind::Join("JX1") => [None, Some(Effect::Erase)],
            _ => [None, None],
        }
    }
    /// Whether it writes tentatively: whether it does is one more choice.
    fn tentative(self) -> bool {
        self.effects().contains(&Some(Effect::Tentative))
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
        self.text_with_calls(&BTreeSet::new())
    }

    /// The steps `text_with_calls` may swap for a call: those that engrave
    /// or read one key. Which ones it does depends on the graph.
    fn callable(&self) -> BTreeSet<usize> {
        let salt = self.kinds.len() + self.parents.iter().map(Vec::len).sum::<usize>();
        (0..self.kinds.len())
            .filter(|&i| matches!(self.kinds[i], Kind::Step("E0" | "E1" | "R0" | "R1")))
            .filter(|&i| (i + salt).is_multiple_of(2))
            .collect()
    }

    /// The plan, with the nodes in `calls` running a one-node called plan
    /// `c<module>` instead of their module, plus those called plans.
    fn text_with_calls(&self, calls: &BTreeSet<usize>) -> String {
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
        let mut nodes: Vec<String> = self
            .kinds
            .iter()
            .enumerate()
            .map(|(i, k)| match (calls.contains(&i), k.module()) {
                (true, m @ ("E0" | "E1")) => {
                    format!("n{i} = {{ call = \"c{m}\", outputs = {{ k{0} = \"k{0}\" }} }}", &m[1..])
                }
                (true, m @ ("R0" | "R1")) => {
                    format!("n{i} = {{ call = \"c{m}\", inputs = {{ k{0} = \"k{0}\" }} }}", &m[1..])
                }
                (_, m) => format!("n{i} = {{ module = \"{m}\" }}"),
            })
            .collect();
        nodes.push("err = { module = \"T\" }".into());
        let mut text = format!(
            "[plans.p]\nroot = \"n0\"\nterminal = \"err\"\non_conflict = \"{}\"\nlinks = [{}]\n[plans.p.nodes]\n{}\n",
            if self.drop { "drop" } else { "error" },
            links.join(", "),
            nodes.join("\n")
        );
        if !calls.is_empty() {
            for (m, key, list) in
                [("E0", "k0", "outputs"), ("E1", "k1", "outputs"), ("R0", "k0", "inputs"), ("R1", "k1", "inputs")]
            {
                text.push_str(&format!(
                    "[plans.c{m}]\n{list} = [\"{key}\"]\nroot = \"n\"\n[plans.c{m}.nodes]\nn = {{ module = \"{m}\" }}\n"
                ));
            }
        }
        text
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

/// Plans of 4 to 12 nodes, each node with one or two incoming links.
fn graph() -> impl Strategy<Value = Graph> {
    graph_with(4..13, 0.0)
}

/// Plans of `sizes` nodes, where a node gets a third incoming link with
/// probability `third`.
fn graph_with(sizes: std::ops::Range<usize>, third: f64) -> impl Strategy<Value = Graph> {
    (sizes, any::<bool>()).prop_flat_map(move |(n, drop)| {
        let kind = prop_oneof![
            3 => prop_oneof![
                3 => Just("E0"), 3 => Just("E1"), 2 => Just("T0"), 2 => Just("T1"), 1 => Just("X0"), 1 => Just("X1"),
                3 => Just("R0"), 3 => Just("R1"), 3 => Just("N")
            ]
            .prop_map(Kind::Step),
            1 => Just(Kind::Branch),
            1 => Just(Kind::Multi),
            2 => prop_oneof![3 => Just("J"), 2 => Just("JE1"), 1 => Just("JT0"), 1 => Just("JR0"), 1 => Just("JP"),
                1 => Just("JPE0"), 1 => Just("JX1")]
                .prop_map(Kind::Join),
        ];
        let middle = proptest::collection::vec(kind, n - 2);
        let parents = proptest::collection::vec(
            (
                any::<proptest::sample::Index>(),
                any::<proptest::sample::Index>(),
                any::<bool>(),
                proptest::bool::weighted(0.75),
                any::<proptest::sample::Index>(),
                proptest::bool::weighted(third),
            ),
            n,
        );
        (middle, parents, proptest::bool::weighted(0.75), any::<bool>(), any::<bool>()).prop_map(
            move |(middle, picks, repair, probes, near)| {
                let mut kinds = vec![Kind::Decode];
                kinds.extend(middle);
                kinds.push(Kind::Encode);
                let mut parents = vec![Vec::new()];
                // Half the plans link mostly to recent nodes, for long chains and
                // deep nesting; the others anywhere earlier.
                let pick = |i: proptest::sample::Index, v: usize| {
                    if near { v - 1 - i.index(v.min(3)) } else { i.index(v) }
                };
                for (v, &(a, b, two, _, c, three)) in picks.iter().enumerate().skip(1) {
                    let mut ps = vec![pick(a, v)];
                    for (index, wanted) in [(b, two), (c, two && three)] {
                        let q = pick(index, v);
                        if wanted && !ps.contains(&q) {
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
                    for (v, &(_, _, _, make_join, _, _)) in picks.iter().enumerate().skip(1).take(n - 2) {
                        let ps = g.parents[v].len();
                        let kids = g.children(v).len();
                        g.kinds[v] = match g.kinds[v] {
                            Kind::Join(_) if ps < 2 => Kind::Step("N"),
                            Kind::Branch | Kind::Multi if kids == 0 => Kind::Step("N"),
                            Kind::Step(m) if ps >= 2 && make_join => Kind::Join(match m {
                                "E1" => "JE1",
                                "T0" => "JT0",
                                _ => "J",
                            }),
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
            },
        )
    })
}

/// A path's map: for each key, present or not, the change that set it, and
/// whether that change engraved it.
#[derive(Clone, Debug)]
struct Token {
    keys: [(bool, u64, bool); 2],
}

/// What happens under one choice of every branch, multibranch and tentative
/// write.
#[derive(Default, Debug)]
struct Outcome {
    /// Non-join nodes where two paths arrived.
    concurrent: BTreeSet<usize>,
    /// (node, key) where a required read ran on a missing key.
    missing: BTreeSet<(usize, usize)>,
    /// (node, key) where a required read ran with the key present.
    present: BTreeSet<(usize, usize)>,
    /// Keys whose engraving was written again, or merged with another write.
    twice: BTreeSet<usize>,
    /// (key, writer, writer), lower node first: the two writes that clashed.
    /// Left out when one value came from a conflict a join dropped.
    clashes: BTreeSet<(usize, usize, usize)>,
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
    // The node that made each change, by `seq`; `None` for the initial map
    // and for a conflict a join dropped.
    let mut writer: Vec<Option<usize>> = vec![None];
    let clash = |out: &mut Outcome, key: usize, a: Option<usize>, b: Option<usize>| {
        out.twice.insert(key);
        if let (Some(a), Some(b)) = (a, b) {
            out.clashes.insert((key, a.min(b), a.max(b)));
        }
    };
    let sends = |p: usize, c: usize| -> bool {
        match g.kinds[p] {
            Kind::Branch | Kind::Multi => choice[&p].contains(&c),
            _ => true,
        }
    };
    // What node `v` writes into `key`, given its tentative choice: `None` if
    // it leaves the key alone.
    let writes = |v: usize, key: usize| -> Option<Effect> {
        let effect = g.kinds[v].effects()[key]?;
        (effect != Effect::Tentative || !choice[&v].is_empty()).then_some(effect)
    };
    for v in 0..n {
        let mut arrivals: Vec<Token> = Vec::new();
        if v == 0 {
            arrivals.push(Token { keys: [(false, 0, false), (false, 0, false)] });
        }
        let mut links_used = 0;
        let senders: Vec<usize> =
            g.parents[v].iter().copied().filter(|&p| sends(p, v) && !outputs[p].is_empty()).collect();
        // A join that may be done early continues on some of the paths that
        // arrive: the ones `choice` names.
        let early = matches!(g.kinds[v], Kind::Join("JP" | "JPE0"));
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
            let mut merged = base.clone();
            for key in 0..2 {
                let changed: Vec<(bool, u64, bool)> =
                    arrivals.iter().map(|a| a.keys[key]).filter(|c| c.1 > since[owner]).collect();
                if let Some(effect) = writes(v, key) {
                    // The join's own write wins, after whatever came in.
                    if base.keys[key].2 {
                        clash(&mut out, key, writer[base.keys[key].1 as usize], Some(v));
                    }
                    for c in changed.iter().filter(|c| c.2) {
                        clash(&mut out, key, writer[c.1 as usize], Some(v));
                    }
                    seq += 1;
                    writer.push(Some(v));
                    merged.keys[key] = (effect != Effect::Erase, seq, effect == Effect::Engrave);
                    continue;
                }
                let Some(&first) = changed.first() else { continue };
                // An engraving merged with another write.
                for c in changed.iter().filter(|c| c.2) {
                    for d in changed.iter().filter(|d| d.1 != c.1) {
                        clash(&mut out, key, writer[c.1 as usize], writer[d.1 as usize]);
                    }
                }
                if changed.iter().all(|c| c.1 == first.1) || changed.iter().all(|c| !c.0) {
                    merged.keys[key] = first;
                } else {
                    // Dropped; under "error" the request fails here, but the
                    // shape is still followed for the meeting rule.
                    out.failed |= !g.drop;
                    seq += 1;
                    writer.push(None);
                    merged.keys[key] = (false, seq, false);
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
                for (key, slot) in t.keys.iter_mut().enumerate() {
                    if let Some(effect) = writes(v, key) {
                        if slot.2 {
                            // Written again after its engraving.
                            clash(&mut out, key, writer[slot.1 as usize], Some(v));
                        }
                        seq += 1;
                        writer.push(Some(v));
                        *slot = (effect != Effect::Erase, seq, effect == Effect::Engrave);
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

/// Every choice of every branch (one child), multibranch (any set), partial
/// join (which paths it continues on) and tentative write (whether it
/// writes).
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
            Kind::Join("JP" | "JPE0") => {
                let ps = &g.parents[v];
                (1..1u32 << ps.len())
                    .map(|mask| ps.iter().enumerate().filter(|(i, _)| mask & (1 << i) != 0).map(|(_, &p)| p).collect())
                    .collect()
            }
            // Writes, or doesn't.
            k if k.tentative() => vec![Vec::new(), vec![1]],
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
        check(&g)?;
    }
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: std::env::var("RULES_WIDE_CASES").ok().and_then(|v| v.parse().ok()).unwrap_or(2_000),
        ..ProptestConfig::default()
    })]

    /// Larger plans, and joins with three incoming links.
    #[test]
    fn the_plan_rules_match_brute_force_on_wider_plans(g in graph_with(4..17, 0.3)) {
        check(&g)?;
    }
}

/// The checks' messages for a plans file, sorted.
fn verdict(text: &str) -> Vec<String> {
    let file = PlansFile::from_toml_str(text).unwrap();
    let mut errors: Vec<String> = match compile_all(&file, &registry()) {
        Ok(_) => Vec::new(),
        Err(d) => d.0.iter().map(ToString::to_string).collect(),
    };
    errors.sort();
    errors
}

/// Compares the checks' verdict on `g` with what every run of it does, and
/// with the same plan calling plans instead of some steps.
fn check(g: &Graph) -> Result<(), TestCaseError> {
    {
        let text = g.text();
        let errors = verdict(&text);
        let calls = g.callable();
        if !calls.is_empty() {
            let with_calls = g.text_with_calls(&calls);
            // A call node is labelled `call cE0` where the step said `E0`.
            let same: Vec<String> = verdict(&with_calls).iter().map(|m| m.replace("`call c", "`")).collect();
            prop_assert_eq!(&same, &errors, "a plan calling plans vs the same plan inlined\n{}", with_calls);
        }
        let idom = g.idom();
        let outcomes: Vec<Outcome> =
            choices(g).iter().map(|c| simulate(g, c, &idom)).filter(|o| !o.impossible).collect();

        // Where paths meet: rejected exactly where two can arrive.
        let flagged: BTreeSet<usize> = errors
            .iter()
            .filter(|m| m.contains("can both arrive in one request"))
            .filter_map(|m| node_index(m))
            .collect();
        let concurrent: BTreeSet<usize> = outcomes.iter().flat_map(|o| o.concurrent.iter().copied()).collect();
        prop_assert_eq!(&flagged, &concurrent, "meeting rule vs brute force\n{}\n{:?}", text, errors);

        // The written-once and data checks run only once the shape is
        // valid. Their messages, and only theirs, name a key.
        let once_error = |m: &String| m.contains("engrave");
        let data_error = |m: &String| m.contains(": reads `");
        let shape_ok = errors.iter().all(|m| once_error(m) || data_error(m));
        if std::env::var_os("RULES_WHY").is_some() {
            for m in errors.iter().filter(|m| !data_error(m)) {
                let m = m.split(": ").nth(1).unwrap_or(m);
                let m: String = m.chars().filter(|c| !c.is_ascii_digit()).collect();
                println!("WHY {}", m.split(',').next().unwrap_or(&m));
            }
        }
        if !shape_ok {
            return Ok(());
        }
        CHECKED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let strict = |what: &str, needless: String| -> Result<(), TestCaseError> {
            let count = STRICT.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
            let checked = CHECKED.load(std::sync::atomic::Ordering::Relaxed);
            if std::env::var_os("RULES_SHOW_STRICT").is_some() {
                println!("too strict ({what}) on {count} of {checked} plans so far: {needless}\n{text}");
            }
            prop_assert!(
                std::env::var_os("RULES_COUNT_STRICT").is_some(),
                "too strict ({}): {}\n{}\n{:?}",
                what,
                needless,
                text,
                errors
            );
            Ok(())
        };

        // Written once: a key is rejected exactly when, under some choice,
        // its engraving is written again or merged with another write.
        let flagged_once: BTreeSet<usize> = errors
            .iter()
            .filter(|m| once_error(m))
            .filter_map(|m| {
                if m.contains(" `k0`") {
                    Some(0)
                } else if m.contains(" `k1`") {
                    Some(1)
                } else {
                    None
                }
            })
            .collect();
        let twice: BTreeSet<usize> = outcomes.iter().flat_map(|o| o.twice.iter().copied()).collect();
        prop_assert!(
            twice.is_subset(&flagged_once),
            "accepted a key written after its engraving: {:?}\n{}\n{:?}",
            twice.difference(&flagged_once).collect::<Vec<_>>(),
            text,
            errors
        );
        // And each pair of writes that clashes is named: a key rejected for
        // another pair must not hide it.
        let flagged_pairs: BTreeSet<(usize, usize, usize)> = errors
            .iter()
            .filter(|m| once_error(m))
            .filter_map(|m| {
                let at = node_index(m)?;
                let (key, rest) = [0, 1].into_iter().find_map(|k| Some((k, m.split_once(&format!("`k{k}`"))?.1)))?;
                let other: usize = rest.split("`n").nth(1)?.split('`').next()?.parse().ok()?;
                Some((key, at.min(other), at.max(other)))
            })
            .collect();
        let clashes: BTreeSet<(usize, usize, usize)> =
            outcomes.iter().flat_map(|o| o.clashes.iter().copied()).collect();
        prop_assert!(
            clashes.is_subset(&flagged_pairs),
            "accepted two writes that clash (key, writer, writer): {:?}\n{}\n{:?}",
            clashes.difference(&flagged_pairs).collect::<Vec<_>>(),
            text,
            errors
        );
        if !flagged_once.is_subset(&twice) {
            strict("written once", format!("{:?}", flagged_once.difference(&twice).collect::<Vec<_>>()))?;
        }
        if std::env::var_os("RULES_STATS").is_some() {
            let reads = outcomes.iter().flat_map(|o| o.present.iter().chain(&o.missing)).count();
            println!(
                "STATS once={} twice={} reads={} rejected_reads={}",
                flagged_once.len(),
                twice.len(),
                reads,
                errors.iter().filter(|m| data_error(m)).count()
            );
        }
        if !flagged_once.is_empty() {
            return Ok(()); // the data check relies on the written-once rule
        }

        // The data check: sound, and never stricter than it must be.
        let rejected: BTreeSet<(usize, usize)> = errors
            .iter()
            .filter_map(|m| {
                let key = if m.contains("reads `k0`") {
                    0
                } else if m.contains("reads `k1`") {
                    1
                } else {
                    return None;
                };
                Some((node_index(m)?, key))
            })
            .collect();
        let missing: BTreeSet<(usize, usize)> =
            outcomes.iter().filter(|o| !o.failed).flat_map(|o| o.missing.iter().copied()).collect();
        let may_miss: BTreeSet<(usize, usize)> = outcomes.iter().flat_map(|o| o.missing.iter().copied()).collect();
        // Sound: every read that can miss its key is rejected.
        prop_assert!(
            missing.is_subset(&rejected),
            "accepted a read that can miss its key: {:?}\n{}\n{:?}",
            missing.difference(&rejected).collect::<Vec<_>>(),
            text,
            errors
        );
        // Not over-strict: every rejected read can really miss, or never runs at all.
        let runs: BTreeSet<(usize, usize)> =
            outcomes.iter().flat_map(|o| o.present.iter().chain(&o.missing).copied()).collect();
        let needless: Vec<_> = rejected.iter().filter(|r| runs.contains(r) && !may_miss.contains(r)).collect();
        if !needless.is_empty() {
            strict("data", format!("{needless:?}"))?;
        }
    }
    Ok(())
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
