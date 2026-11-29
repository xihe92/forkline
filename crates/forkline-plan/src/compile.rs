//! Checks that need the registry, and compilation into an executable plan.

use std::any::TypeId;
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use forkline_core::{
    Access, BuildContext, FixedBitSet, KeySpec, NodeImpl, NodeKind, Registry, Resolved, ServiceRegistry, Slot,
};

use crate::config::{OnConflict, PlanConfig, PlansFile};
use crate::diagnostic::{Diagnostic, Diagnostics};
use crate::graph::{PlanGraph, check_structure};

/// Index of a node within its [`CompiledPlan`].
pub type NodeId = usize;

/// One interned key.
#[derive(Clone, Debug)]
pub struct KeyInfo {
    /// Plan-level key name (after renames).
    pub name: Arc<str>,
    /// Value type.
    pub type_id: TypeId,
    /// Value type name, for messages.
    pub type_name: &'static str,
}

/// The plan's keys, interned to slots.
#[derive(Clone, Debug, Default)]
pub struct KeyTable {
    keys: Vec<KeyInfo>,
    index: HashMap<Arc<str>, Slot>,
}

impl KeyTable {
    /// Number of slots a request map for this plan needs.
    pub fn len(&self) -> usize {
        self.keys.len()
    }

    /// True when the plan uses no keys.
    pub fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }

    /// Slot of a key, by plan-level name.
    pub fn slot(&self, name: &str) -> Option<Slot> {
        self.index.get(name).copied()
    }

    /// Key information for a slot.
    pub fn info(&self, slot: Slot) -> Option<&KeyInfo> {
        self.keys.get(slot as usize)
    }

    /// All keys, in slot order.
    pub fn iter(&self) -> impl Iterator<Item = &KeyInfo> {
        self.keys.iter()
    }

    fn intern(&mut self, name: &str, type_id: TypeId, type_name: &'static str) -> Result<Slot, &KeyInfo> {
        if let Some(&slot) = self.index.get(name) {
            return match self.keys.get(slot as usize) {
                Some(info) if info.type_id == type_id => Ok(slot),
                Some(info) => Err(info),
                None => Ok(slot),
            };
        }
        let slot = Slot::try_from(self.keys.len()).unwrap_or(Slot::MAX);
        let name: Arc<str> = Arc::from(name);
        self.keys.push(KeyInfo { name: name.clone(), type_id, type_name });
        self.index.insert(name, slot);
        Ok(slot)
    }
}

/// An outgoing edge of a compiled node.
#[derive(Clone, Debug)]
pub struct Edge {
    /// Target node.
    pub to: NodeId,
    /// Branch label, for edges out of a branch.
    pub label: Option<Arc<str>>,
}

/// One node, built and bound to its slots.
#[derive(Clone)]
pub struct CompiledNode {
    /// Node name.
    pub name: Arc<str>,
    /// Registered module name.
    pub module: Arc<str>,
    /// The built module.
    pub imp: NodeImpl,
    /// Slot for each entry of the module's contract, in contract order.
    pub slots: Box<[Slot]>,
    /// Outgoing edges, in link order.
    pub children: Vec<Edge>,
    /// Incoming edges, in link order.
    pub parents: Vec<NodeId>,
    /// Run this fork's paths on separate tasks.
    pub spawn: bool,
    /// The module's contract, in the order of `slots`.
    pub contract: &'static [KeySpec],
    /// The services and thread pools the module resolved while it was built.
    pub resolved: Resolved,
    /// The node's `config` table as written in the plan.
    pub config: Option<toml::Value>,
}

impl CompiledNode {
    /// The node kind.
    pub fn kind(&self) -> NodeKind {
        self.imp.kind()
    }
}

impl fmt::Debug for CompiledNode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CompiledNode")
            .field("name", &self.name)
            .field("module", &self.module)
            .field("kind", &self.kind())
            .field("slots", &self.slots)
            .field("children", &self.children)
            .field("spawn", &self.spawn)
            .finish()
    }
}

/// A validated plan, ready to execute.
#[derive(Clone, Debug)]
pub struct CompiledPlan {
    /// Plan name.
    pub name: Arc<str>,
    /// Root (decode) node.
    pub root: NodeId,
    /// Terminal node.
    pub terminal: NodeId,
    /// Nodes, indexed by [`NodeId`].
    pub nodes: Vec<CompiledNode>,
    /// Interned keys.
    pub keys: KeyTable,
    /// Per-request time budget.
    pub time_budget: Duration,
    /// Merge-conflict policy.
    pub on_conflict: OnConflict,
    /// Problems that don't stop the plan loading but probably are mistakes.
    /// The engine logs them at load; the `check` command prints them.
    pub warnings: Vec<Diagnostic>,
}

impl CompiledPlan {
    /// A node by id.
    pub fn node(&self, id: NodeId) -> Option<&CompiledNode> {
        self.nodes.get(id)
    }
}

/// Compile every plan in a file with no services. See [`compile_all_with`].
pub fn compile_all(file: &PlansFile, registry: &Registry) -> Result<BTreeMap<String, Arc<CompiledPlan>>, Diagnostics> {
    compile_all_with(file, registry, &ServiceRegistry::new())
}

/// Compile every plan in a file. Fails with every problem from every plan.
pub fn compile_all_with(
    file: &PlansFile,
    registry: &Registry,
    services: &ServiceRegistry,
) -> Result<BTreeMap<String, Arc<CompiledPlan>>, Diagnostics> {
    let mut plans = BTreeMap::new();
    let mut diags = Vec::new();
    for (name, plan) in &file.plans {
        match compile_with(name, plan, registry, services) {
            Ok(p) => {
                plans.insert(name.clone(), Arc::new(p));
            }
            Err(d) => diags.extend(d.0),
        }
    }
    if diags.is_empty() { Ok(plans) } else { Err(Diagnostics(diags)) }
}

/// Compile one plan with no services. See [`compile_with`].
pub fn compile(name: &str, plan: &PlanConfig, registry: &Registry) -> Result<CompiledPlan, Diagnostics> {
    compile_with(name, plan, registry, &ServiceRegistry::new())
}

/// Validate one plan against the registry and build its modules, which may
/// resolve services from `services`.
pub fn compile_with(
    name: &str,
    plan: &PlanConfig,
    registry: &Registry,
    services: &ServiceRegistry,
) -> Result<CompiledPlan, Diagnostics> {
    let (graph, mut diags) = check_structure(name, plan);

    // Every module exists.
    let mut kinds: Vec<Option<NodeKind>> = Vec::with_capacity(plan.nodes.len());
    for (node, cfg) in &plan.nodes {
        match registry.get(&cfg.module) {
            Some(entry) => kinds.push(Some(entry.kind())),
            None => {
                diags.push(Diagnostic::node(name, node, format!("module `{}` is not registered", cfg.module)));
                kinds.push(None);
            }
        }
    }

    if let Some(graph) = &graph {
        check_positions(name, plan, graph, &kinds, &mut diags);
    }

    // Keys: renames, interning and type agreement.
    let mut keys = KeyTable::default();
    let mut bindings: Vec<Box<[Slot]>> = Vec::with_capacity(plan.nodes.len());
    for (node, cfg) in &plan.nodes {
        let Some(entry) = registry.get(&cfg.module) else {
            bindings.push(Box::new([]));
            continue;
        };
        let contract = entry.contract();
        for local in cfg.rename.keys() {
            if !contract.iter().any(|k| k.name == local) {
                diags.push(Diagnostic::node(
                    name,
                    node,
                    format!("rename of `{local}`: module `{}` has no key of that name", cfg.module),
                ));
            }
        }
        let mut slots = Vec::with_capacity(contract.len());
        let mut globals: BTreeMap<&str, &str> = BTreeMap::new();
        for spec in contract {
            let global = cfg.rename.get(spec.name).map_or(spec.name, String::as_str);
            if let Some(other) = globals.insert(global, spec.name) {
                diags.push(Diagnostic::node(
                    name,
                    node,
                    format!("keys `{other}` and `{}` both map to plan key `{global}`", spec.name),
                ));
            }
            match keys.intern(global, (spec.type_id)(), (spec.type_name)()) {
                Ok(slot) => slots.push(slot),
                Err(existing) => {
                    diags.push(Diagnostic::node(
                        name,
                        node,
                        format!(
                            "key `{global}` is `{}` here but `{}` elsewhere in the plan",
                            (spec.type_name)(),
                            existing.type_name
                        ),
                    ));
                    slots.push(Slot::MAX);
                }
            }
        }
        bindings.push(slots.into_boxed_slice());
    }

    // Build modules from their config.
    let mut imps: Vec<Option<NodeImpl>> = Vec::with_capacity(plan.nodes.len());
    let mut resolved: Vec<Resolved> = Vec::with_capacity(plan.nodes.len());
    for (node, cfg) in &plan.nodes {
        let used = std::cell::RefCell::new(Resolved::default());
        let cx = BuildContext::recording(name, node, services, &used);
        let built = registry.get(&cfg.module).and_then(|entry| match entry.build(cfg.config.as_ref(), &cx) {
            Ok(imp) => Some(imp),
            Err(e) => {
                diags.push(Diagnostic::node(name, node, format!("module `{}`: {e}", cfg.module)));
                None
            }
        });
        imps.push(built);
        resolved.push(used.into_inner());
    }

    if let (Some(graph), true) = (&graph, diags.is_empty()) {
        check_data_flow(name, plan, graph, registry, &bindings, &keys, &mut diags);
    }

    let graph = match graph {
        Some(g) if diags.is_empty() => g,
        _ => return Err(Diagnostics(diags)),
    };

    let mut nodes = Vec::with_capacity(plan.nodes.len());
    let mut resolved = resolved.into_iter();
    for (i, ((node, cfg), (imp, slots))) in plan.nodes.iter().zip(imps.into_iter().zip(bindings)).enumerate() {
        let Some(imp) = imp else {
            return Err(Diagnostics(vec![Diagnostic::node(name, node, "module was not built")]));
        };
        nodes.push(CompiledNode {
            name: Arc::from(node.as_str()),
            module: Arc::from(cfg.module.as_str()),
            imp,
            slots,
            children: graph.children[i]
                .iter()
                .map(|(to, label)| Edge { to: *to, label: label.as_deref().map(Arc::from) })
                .collect(),
            parents: graph.parents[i].clone(),
            spawn: cfg.spawn,
            contract: registry.get(&cfg.module).map_or(&[], |e| e.contract()),
            resolved: resolved.next().unwrap_or_default(),
            config: cfg.config.clone(),
        });
    }

    let warnings = dead_end_branches(name, &graph, &kinds);
    Ok(CompiledPlan {
        name: Arc::from(name),
        root: graph.root,
        terminal: graph.terminal,
        nodes,
        keys,
        time_budget: Duration::from_millis(plan.time_budget_ms),
        on_conflict: plan.on_conflict,
        warnings,
    })
}

/// Warn about a branch arm that makes the request fail whenever it is chosen:
/// the arm can't reach the encode node, and every route to the encode node
/// passes through the branch. A branch runs once per request, so once it has
/// chosen that arm no path can still produce the reply. (A multibranch arm
/// that ends early is fine as long as another chosen arm goes on, so
/// multibranches aren't checked.)
fn dead_end_branches(name: &str, graph: &PlanGraph, kinds: &[Option<NodeKind>]) -> Vec<Diagnostic> {
    let Some(encode) = kinds.iter().position(|k| *k == Some(NodeKind::Encode)) else {
        return Vec::new();
    };
    // Nodes that can reach the encode node, walking links backwards.
    let mut reaches = vec![false; graph.names.len()];
    let mut queue = vec![encode];
    while let Some(n) = queue.pop() {
        if !std::mem::replace(&mut reaches[n], true) {
            queue.extend(graph.parents[n].iter().copied());
        }
    }
    let mut g = petgraph::graph::DiGraph::<(), ()>::new();
    let ids: Vec<_> = (0..graph.names.len()).map(|_| g.add_node(())).collect();
    for (from, children) in graph.children.iter().enumerate() {
        for (to, _) in children {
            g.add_edge(ids[from], ids[*to], ());
        }
    }
    let doms = petgraph::algo::dominators::simple_fast(&g, ids[graph.root]);
    let Some(on_every_route) = doms.dominators(ids[encode]) else {
        return Vec::new();
    };
    let on_every_route: Vec<usize> = on_every_route.map(|n| n.index()).collect();
    let mut warnings = Vec::new();
    for &branch in &on_every_route {
        if kinds.get(branch).copied().flatten() != Some(NodeKind::Branch) {
            continue;
        }
        for (child, label) in &graph.children[branch] {
            if !reaches[*child] {
                warnings.push(Diagnostic::node(
                    name,
                    &graph.names[branch],
                    format!(
                        "choosing `{}` always fails the request: `{}` can't reach the encode node, and every \
                         path to the reply passes this branch",
                        label.as_deref().unwrap_or_default(),
                        graph.names[*child],
                    ),
                ));
            }
        }
    }
    warnings
}

/// Each node's kind must fit where it sits in the graph.
fn check_positions(
    name: &str,
    plan: &PlanConfig,
    graph: &PlanGraph,
    kinds: &[Option<NodeKind>],
    diags: &mut Vec<Diagnostic>,
) {
    let mut encoders = Vec::new();
    let order = topo_order(graph);
    let flow = Flow::new(graph, &order);
    for (i, (node, cfg)) in plan.nodes.iter().enumerate() {
        let Some(kind) = kinds.get(i).copied().flatten() else {
            continue;
        };
        let children = &graph.children[i];
        let parents = &graph.parents[i];
        let labelled = children.iter().any(|(_, l)| l.is_some());
        let module = &cfg.module;

        if i == graph.root && kind != NodeKind::Decode {
            diags.push(Diagnostic::node(
                name,
                node,
                format!("the root must be a decode module, `{module}` is a {kind}"),
            ));
        }
        if i != graph.root && kind == NodeKind::Decode {
            diags.push(Diagnostic::node(name, node, "a decode module can only be the root"));
        }
        if i == graph.terminal && kind != NodeKind::Terminal {
            diags.push(Diagnostic::node(
                name,
                node,
                format!("the terminal must be a terminal module, `{module}` is a {kind}"),
            ));
        }
        if i != graph.terminal && kind == NodeKind::Terminal {
            diags.push(Diagnostic::node(name, node, "a terminal module can only be the plan's terminal"));
        }
        if labelled && !kind.is_branching() {
            diags.push(Diagnostic::node(
                name,
                node,
                format!("has labelled links, so it must be a branch or multibranch module, `{module}` is a {kind}"),
            ));
        }
        if kind.is_branching() {
            if children.is_empty() {
                diags.push(Diagnostic::node(name, node, "a branch needs at least one labelled link"));
            } else if !labelled {
                diags.push(Diagnostic::node(name, node, "links out of a branch must carry labels"));
            }
        }
        // Where only one path can arrive, as where a branch's arms meet, an
        // ordinary node will do; where two can, a join must merge them.
        if parents.len() >= 2
            && kind != NodeKind::Join
            && let Some((p, q, d)) = flow.concurrent_parents(i, kinds)
        {
            let what = match kinds.get(d).copied().flatten() {
                Some(NodeKind::Branch) => "branch",
                Some(NodeKind::MultiBranch) => "multibranch",
                _ => "fork",
            };
            diags.push(Diagnostic::node(
                name,
                node,
                format!(
                    "has {} incoming links, and the paths through `{}` and `{}` can both arrive in one request \
                     (after {what} `{}`), so it must be a join module, `{module}` is a {kind}",
                    parents.len(),
                    graph.names[p],
                    graph.names[q],
                    graph.names[d],
                ),
            ));
        }
        if kind == NodeKind::Join && parents.len() < 2 {
            diags.push(Diagnostic::node(name, node, "a join needs at least two incoming links"));
        }
        if kind == NodeKind::Encode {
            encoders.push(node.as_str());
            if !children.is_empty() {
                diags.push(Diagnostic::node(
                    name,
                    node,
                    "an encode module ends the plan and cannot have outgoing links",
                ));
            }
        }
        // A multibranch is a fork whose paths are chosen per request; a branch
        // runs one path, so there is nothing to run alongside it.
        if cfg.spawn && !graph.is_fork(i, kind == NodeKind::Branch) {
            diags.push(Diagnostic::node(
                name,
                node,
                "`spawn = true` only applies to a fork or a multibranch with two or more children",
            ));
        }
    }
    match encoders.len() {
        0 => diags.push(Diagnostic::plan(name, "the plan has no encode node")),
        1 => {}
        _ => diags
            .push(Diagnostic::plan(name, format!("the plan has more than one encode node: {}", encoders.join(", ")))),
    }
}

/// Every `in` key must be written upstream on every path that reaches the
/// node, counting only what every request that gets there wrote. Where links
/// meet, they are combined by what their nearest dominating node does: after
/// a fork every path ran, so a key written on any of them counts; after a
/// branch exactly one ran, so it must be written on all of them; after a
/// multibranch any set ran, possibly none, so only what was written before it
/// counts. Links that come through the same arm are combined first, by that
/// arm's own dominating node. A node that may remove a key leaves nothing to
/// rely on. The terminal is exempt: it can run after a failure anywhere.
fn check_data_flow(
    name: &str,
    plan: &PlanConfig,
    graph: &PlanGraph,
    registry: &Registry,
    bindings: &[Box<[Slot]>],
    keys: &KeyTable,
    diags: &mut Vec<Diagnostic>,
) {
    let n = graph.names.len();
    let configs: Vec<_> = plan.nodes.values().collect();
    let entry = |i: usize| configs.get(i).and_then(|c| registry.get(&c.module));
    let contract = |i: usize| entry(i).map(|e| e.contract()).unwrap_or(&[]);
    let kind = |i: usize| entry(i).map(|e| e.kind());

    let order = topo_order(graph);
    let flow = Flow::new(graph, &order);

    let mut available_out = vec![FixedBitSet::with_capacity(keys.len()); n];
    for &i in &order {
        let available = match flow.idom.get(i).copied().flatten() {
            Some(d) if graph.parents[i].len() >= 2 => flow.meet(d, &graph.parents[i], &available_out, &kind),
            _ => {
                let mut a = FixedBitSet::with_capacity(keys.len());
                for &p in &graph.parents[i] {
                    a.union_with(&available_out[p]);
                }
                a
            }
        };
        let mut available = available;
        let slots = bindings.get(i).map_or(&[][..], |b| &b[..]);
        if i != graph.terminal {
            for (spec, &slot) in contract(i).iter().zip(slots) {
                if spec.access == Access::In && !available.contains(slot as usize) {
                    let key = keys.info(slot).map_or(spec.name, |k| &*k.name);
                    let removes = |p: usize| {
                        let bound = bindings.get(p).map_or(&[][..], |b| &b[..]);
                        contract(p).iter().zip(bound).any(|(spec, &s)| {
                            s == slot
                                && matches!(
                                    spec.access,
                                    Access::Unset | Access::OptUnset | Access::OutUnset | Access::InOutUnset
                                )
                        })
                    };
                    let why = explain(graph, &flow, &available_out, &removes, &kind, i, slot);
                    diags.push(Diagnostic::node(
                        name,
                        &graph.names[i],
                        format!(
                            "reads `{key}`, but it is not written upstream on every path{why} \
                             (declare it `opt` if it may be absent)"
                        ),
                    ));
                }
            }
        }
        for (spec, &slot) in contract(i).iter().zip(slots) {
            match spec.access {
                Access::Out | Access::InOut => available.insert(slot as usize),
                // A node that may remove the key leaves nothing to rely on.
                Access::Unset | Access::OptUnset | Access::OutUnset | Access::InOutUnset => {
                    available.set(slot as usize, false);
                }
                Access::In | Access::Opt => {}
            }
        }
        available_out[i] = available;
    }
}

/// Why `slot` isn't available at node `i`: walk back through single links to
/// the node that removed it, or to the meeting point where a path lacks it.
fn explain(
    graph: &PlanGraph,
    flow: &Flow<'_>,
    available_out: &[FixedBitSet],
    removes: &dyn Fn(usize) -> bool,
    kind: &dyn Fn(usize) -> Option<NodeKind>,
    i: usize,
    slot: Slot,
) -> String {
    let mut cur = i;
    for _ in 0..graph.names.len() {
        match graph.parents[cur].as_slice() {
            [] => break,
            [p] => {
                if removes(*p) {
                    return format!(": `{}` may remove it", graph.names[*p]);
                }
                cur = *p;
            }
            many => {
                if let Some(&p) = many.iter().find(|&&p| !available_out[p].contains(slot as usize)) {
                    return format!(": the path through `{}` doesn't write it", graph.names[p]);
                }
                if let Some(d) = flow.idom.get(cur).copied().flatten()
                    && kind(d) == Some(NodeKind::MultiBranch)
                {
                    return format!(": multibranch `{}` may choose none of its arms", graph.names[d]);
                }
                break;
            }
        }
    }
    String::new()
}

/// Nodes in topological order (Kahn). Nodes on a cycle are left out; the
/// graph rules reject cycles.
fn topo_order(graph: &PlanGraph) -> Vec<usize> {
    let n = graph.names.len();
    let mut indegree: Vec<usize> = graph.parents.iter().map(Vec::len).collect();
    let mut order = Vec::with_capacity(n);
    let mut ready: Vec<usize> = (0..n).filter(|&i| indegree[i] == 0).collect();
    while let Some(i) = ready.pop() {
        order.push(i);
        for (c, _) in &graph.children[i] {
            indegree[*c] -= 1;
            if indegree[*c] == 0 {
                ready.push(*c);
            }
        }
    }
    order
}

/// What the plan checks need about the graph's shape.
struct Flow<'g> {
    graph: &'g PlanGraph,
    /// Each node's immediate dominator: the last node every route from the
    /// root to it passes through.
    idom: Vec<Option<usize>>,
    /// The nodes reachable from each node, itself included.
    reach: Vec<FixedBitSet>,
}

impl<'g> Flow<'g> {
    fn new(graph: &'g PlanGraph, order: &[usize]) -> Self {
        let n = graph.names.len();
        let mut g = petgraph::graph::DiGraph::<(), ()>::new();
        let ids: Vec<_> = (0..n).map(|_| g.add_node(())).collect();
        for (from, children) in graph.children.iter().enumerate() {
            for (to, _) in children {
                g.add_edge(ids[from], ids[*to], ());
            }
        }
        let doms = petgraph::algo::dominators::simple_fast(&g, ids[graph.root]);
        let idom = (0..n).map(|i| doms.immediate_dominator(ids[i]).map(|d| d.index())).collect();
        let mut reach = vec![FixedBitSet::with_capacity(n); n];
        for &i in order.iter().rev() {
            let mut bits = FixedBitSet::with_capacity(n);
            bits.insert(i);
            for (c, _) in &graph.children[i] {
                bits.union_with(&reach[*c]);
            }
            reach[i] = bits;
        }
        Self { graph, idom, reach }
    }

    fn dominators_of(&self, mut i: usize) -> Vec<usize> {
        let mut chain = vec![i];
        while let Some(d) = self.idom.get(i).copied().flatten() {
            chain.push(d);
            i = d;
        }
        chain
    }

    /// The nearest node that dominates every node in `nodes`.
    fn common_dominator(&self, nodes: &[usize]) -> Option<usize> {
        let first = self.dominators_of(*nodes.first()?);
        first.into_iter().find(|d| nodes.iter().all(|&x| self.dominators_of(x).contains(d)))
    }

    /// Which of `d`'s outgoing links lead to `x`. A link straight from `d` to
    /// `to` is named by its target.
    fn arms(&self, d: usize, x: usize, to: usize) -> Vec<usize> {
        if x == d {
            return vec![to];
        }
        self.graph.children[d].iter().map(|(c, _)| *c).filter(|c| self.reach[*c].contains(x)).collect()
    }

    /// Two incoming links of node `i` that can both carry a path in one
    /// request, and the node after which they part; `None` when at most one
    /// can. Two links are exclusive when the nearest node dominating both is
    /// a branch and they come through different arms of it: a branch runs one
    /// arm, and anything inside an arm, forks included, has met again by the
    /// time it gets there.
    fn concurrent_parents(&self, i: usize, kinds: &[Option<NodeKind>]) -> Option<(usize, usize, usize)> {
        let parents = &self.graph.parents[i];
        for (a, &p) in parents.iter().enumerate() {
            for &q in &parents[a + 1..] {
                let d = self.common_dominator(&[p, q])?;
                let branch = kinds.get(d).copied().flatten() == Some(NodeKind::Branch);
                let (ap, aq) = (self.arms(d, p, i), self.arms(d, q, i));
                if !branch || ap.iter().any(|x| aq.contains(x)) {
                    return Some((p, q, d));
                }
            }
        }
        None
    }

    /// The keys available where `parents`, all dominated by `d`, meet.
    fn meet(
        &self,
        d: usize,
        parents: &[usize],
        available_out: &[FixedBitSet],
        kind: &dyn Fn(usize) -> Option<NodeKind>,
    ) -> FixedBitSet {
        if let [only] = parents {
            return available_out[*only].clone();
        }
        // A multibranch may choose any set of arms, none included.
        if kind(d) == Some(NodeKind::MultiBranch) {
            return available_out[d].clone();
        }
        // Group the links by which of `d`'s arms lead to them.
        let mut groups: std::collections::BTreeMap<Vec<usize>, Vec<usize>> = std::collections::BTreeMap::new();
        for &p in parents {
            let arms: Vec<usize> = if p == d {
                vec![usize::MAX] // a link straight out of `d`: an arm of its own
            } else {
                self.graph.children[d].iter().map(|(c, _)| *c).filter(|c| self.reach[*c].contains(p)).collect()
            };
            groups.entry(arms).or_default().push(p);
        }
        let intersect = |sets: Vec<FixedBitSet>| {
            let mut it = sets.into_iter();
            let mut acc = it.next().unwrap_or_default();
            for s in it {
                acc.intersect_with(&s);
            }
            acc
        };
        let values: Vec<FixedBitSet> = groups
            .values()
            .map(|group| match self.common_dominator(group) {
                Some(inner) if inner != d && group.len() >= 2 => self.meet(inner, group, available_out, kind),
                // Nothing narrower to go by: only what every link has.
                _ => intersect(group.iter().map(|&p| available_out[p].clone()).collect()),
            })
            .collect();
        if kind(d) == Some(NodeKind::Branch) {
            intersect(values)
        } else {
            let mut acc = FixedBitSet::with_capacity(available_out[d].len());
            for v in values {
                acc.union_with(&v);
            }
            acc
        }
    }
}
