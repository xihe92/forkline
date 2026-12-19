//! Checks that need the registry, and compilation into an executable plan.

use std::any::TypeId;
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use forkline_core::{
    Access, BuildContext, ElementFailure, FixedBitSet, KeySpec, ListOps, NodeImpl, NodeKind, Registry, Resolved,
    ServiceRegistry, Slot,
};

use crate::config::{NodeConfig, OnConflict, OnError, PlanConfig, PlansFile};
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
    /// How to handle a `Vec` of the value type, when a module's contract
    /// gave it; a key only `call` and `for_each` nodes write has none.
    pub list: Option<ListOps>,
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

    fn intern(
        &mut self,
        name: &str,
        type_id: TypeId,
        type_name: &'static str,
        list: Option<ListOps>,
    ) -> Result<Slot, &KeyInfo> {
        if let Some(&slot) = self.index.get(name) {
            return match self.keys.get_mut(slot as usize) {
                Some(info) if info.type_id == type_id => {
                    info.list = info.list.or(list);
                    Ok(slot)
                }
                Some(info) => Err(info),
                None => Ok(slot),
            };
        }
        let slot = Slot::try_from(self.keys.len()).unwrap_or(Slot::MAX);
        let name: Arc<str> = Arc::from(name);
        self.keys.push(KeyInfo { name: name.clone(), type_id, type_name, list });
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

/// What a `call` or `for_each` node runs, bound to the slots of both plans.
#[derive(Clone, Debug)]
pub struct CallNode {
    /// The called plan.
    pub plan: Arc<str>,
    /// The called plan's inputs, each from a slot of this plan:
    /// `(called plan's slot, this plan's slot)`. A `for_each` passes these
    /// to every run; the element goes to [`ForEach::element`].
    pub inputs: Vec<(Slot, Slot)>,
    /// The called plan's outputs, each into a slot of this plan.
    pub outputs: Vec<CallOutput>,
    /// Set for a `for_each` node.
    pub each: Option<ForEach>,
}

/// One output of a called plan, and where the caller keeps it.
#[derive(Clone, Debug)]
pub struct CallOutput {
    /// The called plan's slot.
    pub from: Slot,
    /// This plan's slot.
    pub to: Slot,
    /// A `for_each`: how to collect the runs' values into a `Vec`.
    pub collect: Option<ListOps>,
}

/// How a `for_each` node runs its called plan.
#[derive(Clone, Debug)]
pub struct ForEach {
    /// This plan's slot holding the list.
    pub list: Slot,
    /// The called plan's slot each element goes to.
    pub element: Slot,
    /// How to split the list into elements.
    pub split: ListOps,
    /// How many runs may go at once.
    pub concurrency: usize,
    /// What a failed run does.
    pub on_error: OnError,
    /// With `on_error = "collect"`: this plan's slot that lists the failures.
    pub failed: Option<Slot>,
}

/// The module behind a `call` or `for_each` node. The engine runs those
/// nodes itself, from [`CompiledNode::call`]; this only answers if something
/// calls the node as a module.
struct CallStep;

impl forkline_core::node::erased::DynModule for CallStep {
    fn dyn_call<'a>(
        &'a self,
        _cx: &'a forkline_core::Ctx,
        _map: &'a mut forkline_core::RequestMap,
        _slots: &'a [Slot],
    ) -> forkline_core::node::BoxFuture<'a, Result<(), forkline_core::NodeError>> {
        Box::pin(std::future::ready(Err(forkline_core::NodeError::internal("a call node runs only in the engine"))))
    }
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
    /// For a `call` or `for_each` node, what it runs. Its `imp` is then a
    /// placeholder, and its contract empty.
    pub call: Option<Arc<CallNode>>,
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
            .field("call", &self.call)
            .finish()
    }
}

/// A validated plan, ready to execute.
#[derive(Clone, Debug)]
pub struct CompiledPlan {
    /// Plan name.
    pub name: Arc<str>,
    /// Root node: the decode node of a served plan.
    pub root: NodeId,
    /// Terminal node of a served plan; `None` for a called plan.
    pub terminal: Option<NodeId>,
    /// A called plan's inputs, by name, with their slots.
    pub inputs: Vec<(Arc<str>, Slot)>,
    /// A called plan's outputs, by name, with their slots.
    pub outputs: Vec<(Arc<str>, Slot)>,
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

    /// True for a called plan: one a `call` or `for_each` node runs, with no
    /// terminal.
    pub fn is_called(&self) -> bool {
        self.terminal.is_none()
    }

    /// The called plans this plan's `call` and `for_each` nodes run.
    pub fn callees(&self) -> impl Iterator<Item = &Arc<str>> {
        self.nodes.iter().filter_map(|n| n.call.as_ref().map(|c| &c.plan))
    }
}

/// Compile every plan in a file with no services. See [`compile_all_with`].
pub fn compile_all(file: &PlansFile, registry: &Registry) -> Result<BTreeMap<String, Arc<CompiledPlan>>, Diagnostics> {
    compile_all_with(file, registry, &ServiceRegistry::new())
}

/// Compile every plan in a file. Fails with every problem from every plan.
///
/// Called plans are compiled before the plans that call them, so a `call`
/// or `for_each` node sees its called plan's inputs, outputs and types.
pub fn compile_all_with(
    file: &PlansFile,
    registry: &Registry,
    services: &ServiceRegistry,
) -> Result<BTreeMap<String, Arc<CompiledPlan>>, Diagnostics> {
    let mut diags = Vec::new();
    let (order, blocked) = call_order(file, &mut diags);
    let mut plans: BTreeMap<String, Arc<CompiledPlan>> = BTreeMap::new();
    let mut failed: std::collections::BTreeSet<&str> = std::collections::BTreeSet::new();
    for name in order {
        let Some(plan) = file.plans.get(name) else { continue };
        if blocked.contains(&name) {
            failed.insert(name.as_str());
            continue;
        }
        // A call into a plan that failed to compile is reported there.
        if plan.calls().any(|(_, callee)| failed.contains(callee)) {
            failed.insert(name.as_str());
            continue;
        }
        match compile_in(name, plan, registry, services, &plans) {
            Ok(p) => {
                plans.insert(name.clone(), Arc::new(p));
            }
            Err(d) => {
                failed.insert(name.as_str());
                diags.extend(d.0);
            }
        }
    }
    if diags.is_empty() { Ok(plans) } else { Err(Diagnostics(diags)) }
}

/// The plans in an order where every called plan comes before its callers,
/// and the plans not to compile because a call of theirs can't be resolved:
/// it names a plan that isn't there or is served, or the calls form a cycle.
fn call_order<'f>(file: &'f PlansFile, diags: &mut Vec<Diagnostic>) -> (Vec<&'f String>, Vec<&'f String>) {
    let mut blocked = Vec::new();
    for (name, plan) in &file.plans {
        for (node, callee) in plan.calls() {
            let problem = match file.plans.get(callee) {
                None => Some(format!("runs plan `{callee}`, which is not in this file")),
                Some(target) if !target.is_called() => Some(format!(
                    "runs plan `{callee}`, which is served (it has a terminal); only a plan without a terminal can \
                     be called"
                )),
                Some(_) => None,
            };
            if let Some(message) = problem {
                diags.push(Diagnostic::node(name, node, message));
                if !blocked.contains(&name) {
                    blocked.push(name);
                }
            }
        }
    }
    // Depth first, callees first; a plan met again while still open is on a cycle.
    #[derive(Clone, Copy, PartialEq)]
    enum Mark {
        Open,
        Done,
    }
    fn visit<'f>(
        name: &'f String,
        file: &'f PlansFile,
        marks: &mut BTreeMap<&'f String, Mark>,
        path: &mut Vec<&'f String>,
        order: &mut Vec<&'f String>,
        cycles: &mut Vec<Vec<&'f String>>,
    ) {
        match marks.get(name) {
            Some(Mark::Done) => return,
            Some(Mark::Open) => {
                let start = path.iter().position(|p| *p == name).unwrap_or(0);
                cycles.push(path[start..].to_vec());
                return;
            }
            None => {}
        }
        marks.insert(name, Mark::Open);
        path.push(name);
        if let Some(plan) = file.plans.get(name) {
            for (_, callee) in plan.calls() {
                if let Some((key, _)) = file.plans.get_key_value(callee) {
                    visit(key, file, marks, path, order, cycles);
                }
            }
        }
        path.pop();
        marks.insert(name, Mark::Done);
        order.push(name);
    }
    let mut marks = BTreeMap::new();
    let mut order = Vec::new();
    let mut cycles = Vec::new();
    for name in file.plans.keys() {
        visit(name, file, &mut marks, &mut Vec::new(), &mut order, &mut cycles);
    }
    for cycle in cycles {
        let mut words: Vec<String> = cycle.iter().map(|p| format!("`{p}`")).collect();
        words.push(format!("`{}`", cycle[0]));
        let chain = words.join(" calls ");
        diags.push(Diagnostic::plan(cycle[0], format!("the calls form a cycle: {chain}")));
        for name in cycle {
            if !blocked.contains(&name) {
                blocked.push(name);
            }
        }
    }
    (order, blocked)
}

/// Compile one plan with no services. See [`compile_with`].
pub fn compile(name: &str, plan: &PlanConfig, registry: &Registry) -> Result<CompiledPlan, Diagnostics> {
    compile_with(name, plan, registry, &ServiceRegistry::new())
}

/// Validate one plan against the registry and build its modules, which may
/// resolve services from `services`. A plan with `call` or `for_each` nodes
/// needs the plans they call: compile it with [`compile_all_with`], or
/// [`compile_in`].
pub fn compile_with(
    name: &str,
    plan: &PlanConfig,
    registry: &Registry,
    services: &ServiceRegistry,
) -> Result<CompiledPlan, Diagnostics> {
    compile_in(name, plan, registry, services, &BTreeMap::new())
}

/// Like [`compile_with`], with the compiled plans its `call` and `for_each`
/// nodes may run.
pub fn compile_in(
    name: &str,
    plan: &PlanConfig,
    registry: &Registry,
    services: &ServiceRegistry,
    called: &BTreeMap<String, Arc<CompiledPlan>>,
) -> Result<CompiledPlan, Diagnostics> {
    let (graph, mut diags) = check_structure(name, plan);

    // Every module exists, and every called plan.
    let mut kinds: Vec<Option<NodeKind>> = Vec::with_capacity(plan.nodes.len());
    for (node, cfg) in &plan.nodes {
        if let Some(callee) = cfg.called_plan() {
            if called.contains_key(callee) {
                kinds.push(Some(NodeKind::Module));
            } else {
                diags.push(Diagnostic::node(
                    name,
                    node,
                    format!("runs plan `{callee}`, which is not a loaded called plan"),
                ));
                kinds.push(None);
            }
            continue;
        }
        let Some(module) = cfg.module.as_deref() else {
            kinds.push(None);
            continue;
        };
        match registry.get(module) {
            Some(entry) => kinds.push(Some(entry.kind())),
            None => {
                diags.push(Diagnostic::node(name, node, format!("module `{module}` is not registered")));
                kinds.push(None);
            }
        }
    }

    if let Some(graph) = &graph {
        check_positions(name, plan, graph, &kinds, &mut diags);
    }

    // Keys: renames, interning and type agreement. `uses` lists what each
    // node does to which slot, for the data checks.
    let mut keys = KeyTable::default();
    let mut bindings: Vec<Box<[Slot]>> = Vec::with_capacity(plan.nodes.len());
    let mut uses: Vec<Vec<(Access, Slot)>> = Vec::with_capacity(plan.nodes.len());
    let mut calls: Vec<Option<Arc<CallNode>>> = Vec::with_capacity(plan.nodes.len());
    for (node, cfg) in &plan.nodes {
        if let Some(callee) = cfg.called_plan().and_then(|c| called.get(c)) {
            let (call, used) = bind_call(name, node, cfg, callee, &mut keys, &mut diags);
            bindings.push(Box::new([]));
            uses.push(used);
            calls.push(call.map(Arc::new));
            continue;
        }
        calls.push(None);
        let Some(entry) = cfg.module.as_deref().and_then(|m| registry.get(m)) else {
            bindings.push(Box::new([]));
            uses.push(Vec::new());
            continue;
        };
        let module = entry.name();
        let contract = entry.contract();
        for local in cfg.rename.keys() {
            if !contract.iter().any(|k| k.name == local) {
                diags.push(Diagnostic::node(
                    name,
                    node,
                    format!("rename of `{local}`: module `{module}` has no key of that name"),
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
            match keys.intern(global, (spec.type_id)(), (spec.type_name)(), Some((spec.list)())) {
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
        uses.push(contract.iter().map(|spec| spec.access).zip(slots.iter().copied()).collect());
        bindings.push(slots.into_boxed_slice());
    }

    // A called plan's inputs and outputs take their types from the nodes
    // that use them.
    let mut inputs = Vec::new();
    let mut outputs = Vec::new();
    for (what, list, out) in [("input", &plan.inputs, &mut inputs), ("output", &plan.outputs, &mut outputs)] {
        for key in list {
            match keys.slot(key) {
                Some(slot) => out.push((Arc::from(key.as_str()), slot)),
                None => diags.push(Diagnostic::plan(
                    name,
                    format!(
                        "{what} `{key}` is not {} by any node, so its type is unknown",
                        if what == "input" { "read" } else { "written" }
                    ),
                )),
            }
        }
    }

    // Build modules from their config.
    let mut imps: Vec<Option<NodeImpl>> = Vec::with_capacity(plan.nodes.len());
    let mut resolved: Vec<Resolved> = Vec::with_capacity(plan.nodes.len());
    for (node, cfg) in &plan.nodes {
        if cfg.called_plan().is_some() {
            imps.push(Some(NodeImpl::Module(Arc::new(CallStep))));
            resolved.push(Resolved::default());
            continue;
        }
        let used = std::cell::RefCell::new(Resolved::default());
        let cx = BuildContext::recording(name, node, services, &used);
        let built = cfg.module.as_deref().and_then(|module| registry.get(module)).and_then(|entry| {
            match entry.build(cfg.config.as_ref(), &cx) {
                Ok(imp) => Some(imp),
                Err(e) => {
                    diags.push(Diagnostic::node(name, node, format!("module `{}`: {e}", entry.name())));
                    None
                }
            }
        });
        imps.push(built);
        resolved.push(used.into_inner());
    }

    if let (Some(graph), true) = (&graph, diags.is_empty()) {
        let partial: Vec<bool> = plan
            .nodes
            .values()
            .map(|cfg| cfg.module.as_deref().and_then(|m| registry.get(m)).is_some_and(|e| e.partial()))
            .collect();
        let shape = Shape { kinds: &kinds, partial: &partial, uses: &uses };
        check_data_flow(name, plan, graph, &shape, &keys, &inputs, &outputs, &mut diags);
    }

    let graph = match graph {
        Some(g) if diags.is_empty() => g,
        _ => return Err(Diagnostics(diags)),
    };

    let mut nodes = Vec::with_capacity(plan.nodes.len());
    let mut resolved = resolved.into_iter();
    let mut calls = calls.into_iter();
    for (i, ((node, cfg), (imp, slots))) in plan.nodes.iter().zip(imps.into_iter().zip(bindings)).enumerate() {
        let Some(imp) = imp else {
            return Err(Diagnostics(vec![Diagnostic::node(name, node, "module was not built")]));
        };
        nodes.push(CompiledNode {
            name: Arc::from(node.as_str()),
            module: Arc::from(cfg.label().as_str()),
            imp,
            slots,
            children: graph.children[i]
                .iter()
                .map(|(to, label)| Edge { to: *to, label: label.as_deref().map(Arc::from) })
                .collect(),
            parents: graph.parents[i].clone(),
            spawn: cfg.spawn,
            contract: cfg.module.as_deref().and_then(|m| registry.get(m)).map_or(&[], |e| e.contract()),
            resolved: resolved.next().unwrap_or_default(),
            config: cfg.config.clone(),
            call: calls.next().flatten(),
        });
    }

    let warnings = dead_end_branches(name, &graph, &kinds);
    Ok(CompiledPlan {
        name: Arc::from(name),
        root: graph.root,
        terminal: graph.terminal,
        inputs,
        outputs,
        nodes,
        keys,
        time_budget: Duration::from_millis(plan.time_budget_ms),
        on_conflict: plan.on_conflict,
        warnings,
    })
}

/// Bind a `call` or `for_each` node to the plan it runs: each key it passes
/// or receives gets the called plan's type in this plan. Returns the binding
/// (`None` when something didn't match) and what the node does to which
/// slot, for the data checks: it reads every key it passes, and engraves
/// every key it receives.
fn bind_call(
    plan: &str,
    node: &str,
    cfg: &NodeConfig,
    callee: &CompiledPlan,
    keys: &mut KeyTable,
    diags: &mut Vec<Diagnostic>,
) -> (Option<CallNode>, Vec<(Access, Slot)>) {
    let before = diags.len();
    let callee_name = &*callee.name;
    let mut uses = Vec::new();
    let mut fail = |message: String| diags.push(Diagnostic::node(plan, node, message));
    let slot_in = |list: &[(Arc<str>, Slot)], key: &str| list.iter().find(|(k, _)| &**k == key).map(|&(_, s)| s);

    // The caller's key gets the called plan's type, or this message.
    let mut intern = |caller_key: &str,
                      type_id: TypeId,
                      type_name: &'static str,
                      list: Option<ListOps>,
                      what: &dyn Fn(&str) -> String,
                      fail: &mut dyn FnMut(String)|
     -> Slot {
        match keys.intern(caller_key, type_id, type_name, list) {
            Ok(slot) => slot,
            Err(existing) => {
                fail(what(existing.type_name));
                Slot::MAX
            }
        }
    };

    // Every input of the called plan comes from somewhere.
    let as_key = cfg.for_each.as_ref().and(cfg.as_key.as_deref());
    for (input, _) in &callee.inputs {
        if !cfg.inputs.contains_key(&**input) && as_key != Some(&**input) {
            fail(format!("`{callee_name}` needs input `{input}`; pass it in `inputs`"));
        }
    }
    let mut inputs = Vec::new();
    for (called_key, caller_key) in &cfg.inputs {
        let Some(from) = slot_in(&callee.inputs, called_key) else {
            fail(format!("`{callee_name}` has no input `{called_key}`"));
            continue;
        };
        let Some(info) = callee.keys.info(from) else { continue };
        let what = |here: &str| {
            format!(
                "input `{called_key}` is `{}` in `{callee_name}`, but `{caller_key}` is `{here}` here",
                info.type_name
            )
        };
        let slot = intern(caller_key, info.type_id, info.type_name, info.list, &what, &mut fail);
        inputs.push((from, slot));
        uses.push((Access::Read, slot));
    }

    let each = cfg.for_each.as_deref();
    let mut outputs = Vec::new();
    let mut received = std::collections::BTreeSet::new();
    for (called_key, caller_key) in &cfg.outputs {
        if !received.insert(caller_key.as_str()) {
            fail(format!("two outputs go to `{caller_key}`"));
            continue;
        }
        let Some(from) = slot_in(&callee.outputs, called_key) else {
            fail(format!("`{callee_name}` has no output `{called_key}`"));
            continue;
        };
        let Some(info) = callee.keys.info(from) else { continue };
        let (type_id, type_name, list, collect) = match each {
            None => (info.type_id, info.type_name, info.list, None),
            Some(_) => match info.list {
                Some(ops) => ((ops.type_id)(), (ops.type_name)(), None, Some(ops)),
                None => {
                    fail(format!(
                        "can't collect output `{called_key}` of `{callee_name}` into a list: no module gives its type"
                    ));
                    continue;
                }
            },
        };
        let what = |here: &str| {
            format!(
                "output `{called_key}` of `{callee_name}` makes `{caller_key}` a `{type_name}`, but it is `{here}` here"
            )
        };
        let slot = intern(caller_key, type_id, type_name, list, &what, &mut fail);
        outputs.push(CallOutput { from, to: slot, collect });
        uses.push((Access::Engraved, slot));
    }

    let mut for_each = None;
    if let (Some(list_key), Some(as_key)) = (each, as_key) {
        match slot_in(&callee.inputs, as_key).and_then(|s| Some((s, callee.keys.info(s)?))) {
            None => fail(format!("`as = \"{as_key}\"`, but `{callee_name}` has no input `{as_key}`")),
            Some((element, info)) => match info.list {
                None => fail(format!("can't split a list into `{as_key}`: no module gives its type")),
                Some(split) => {
                    let what = |here: &str| {
                        format!(
                            "`{list_key}` is `{here}` here, not a list of `{}` (`{}`), which `{callee_name}` takes \
                             as `{as_key}`",
                            info.type_name,
                            (split.type_name)()
                        )
                    };
                    let list = intern(list_key, (split.type_id)(), (split.type_name)(), None, &what, &mut fail);
                    uses.push((Access::Read, list));
                    let failed = cfg.failed.as_deref().map(|key| {
                        let what =
                            |here: &str| format!("`failed` makes `{key}` a list of failures, but it is `{here}` here");
                        let slot = intern(
                            key,
                            TypeId::of::<Vec<ElementFailure>>(),
                            std::any::type_name::<Vec<ElementFailure>>(),
                            None,
                            &what,
                            &mut fail,
                        );
                        uses.push((Access::Engraved, slot));
                        slot
                    });
                    for_each = Some(ForEach {
                        list,
                        element,
                        split,
                        concurrency: cfg.concurrency.unwrap_or(1),
                        on_error: cfg.on_error.unwrap_or_default(),
                        failed,
                    });
                }
            },
        }
    }
    drop(fail);
    if diags.len() > before {
        return (None, uses);
    }
    (Some(CallNode { plan: callee.name.clone(), inputs, outputs, each: for_each }), uses)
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
    let called = plan.is_called();
    for (i, (node, cfg)) in plan.nodes.iter().enumerate() {
        let Some(kind) = kinds.get(i).copied().flatten() else {
            continue;
        };
        let children = &graph.children[i];
        let parents = &graph.parents[i];
        let labelled = children.iter().any(|(_, l)| l.is_some());
        let module = cfg.label();

        if called && matches!(kind, NodeKind::Decode | NodeKind::Encode | NodeKind::Terminal) {
            diags.push(Diagnostic::node(
                name,
                node,
                format!(
                    "a called plan has no {kind} node: its inputs are in the map when it starts, its outputs go back \
                     to the caller, and a failure fails the caller's node; `{module}` is a {kind} module"
                ),
            ));
            continue;
        }
        if !called && i == graph.root && kind != NodeKind::Decode {
            diags.push(Diagnostic::node(
                name,
                node,
                format!("the root must be a decode module, `{module}` is a {kind}"),
            ));
        }
        if !called && i != graph.root && kind == NodeKind::Decode {
            diags.push(Diagnostic::node(name, node, "a decode module can only be the root"));
        }
        if graph.is_terminal(i) && kind != NodeKind::Terminal {
            diags.push(Diagnostic::node(
                name,
                node,
                format!("the terminal must be a terminal module, `{module}` is a {kind}"),
            ));
        }
        if !graph.is_terminal(i) && kind == NodeKind::Terminal {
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
        // runs one path, so there is nothing to run alongside it. A
        // `for_each` node's runs can go on their own tasks too.
        if cfg.spawn && cfg.for_each.is_none() && !graph.is_fork(i, kind == NodeKind::Branch) {
            diags.push(Diagnostic::node(
                name,
                node,
                "`spawn = true` only applies to a fork, a multibranch with two or more children, or a `for_each` node",
            ));
        }
    }
    if called {
        return;
    }
    match encoders.len() {
        0 => diags.push(Diagnostic::plan(name, "the plan has no encode node")),
        1 => {}
        _ => diags
            .push(Diagnostic::plan(name, format!("the plan has more than one encode node: {}", encoders.join(", ")))),
    }
}

/// What the data checks know about each node: its kind, whether it is a
/// partial join, and what it does to which slot.
struct Shape<'a> {
    kinds: &'a [Option<NodeKind>],
    partial: &'a [bool],
    uses: &'a [Vec<(Access, Slot)>],
}

/// Every required key (`read k: T`) must be written upstream on every path that reaches the
/// node, counting only what every request that gets there wrote. Where links
/// meet, they are combined by what their nearest dominating node does: after
/// a fork every path ran, so a key written on any of them counts; after a
/// branch exactly one ran, so it must be written on all of them; after a
/// multibranch any set ran, possibly none, so only what was written before it
/// counts. Links that come through the same arm are combined first, by that
/// arm's own dominating node. A node that may erase a key leaves nothing to
/// rely on. The terminal is exempt: it can run after a failure anywhere.
///
/// These rules look at each node once, so they can't tell that two links
/// lacking a key depend on the same choice. A read they reject is tried again
/// with each combination of the branch and multibranch choices before it
/// (see [`Data::every_choice`]), up to the plan's `choice_cases`.
///
/// A called plan's inputs are there when its root runs, and nothing in it
/// may change them. Its outputs must be there at its end, checked like the
/// reads of a node every leaf links to (see [`check_end`]).
#[allow(clippy::too_many_arguments)]
fn check_data_flow(
    name: &str,
    plan: &PlanConfig,
    graph: &PlanGraph,
    shape: &Shape<'_>,
    keys: &KeyTable,
    inputs: &[(Arc<str>, Slot)],
    outputs: &[(Arc<str>, Slot)],
    diags: &mut Vec<Diagnostic>,
) {
    let kind = |i: usize| shape.kinds.get(i).copied().flatten();
    let partial = |i: usize| shape.partial.get(i).copied().unwrap_or(false);
    let uses = |i: usize| shape.uses.get(i).map_or(&[][..], |u| &u[..]);

    let mut start = FixedBitSet::with_capacity(keys.len());
    for &(_, slot) in inputs {
        start.insert(slot as usize);
    }
    for (i, node) in graph.names.iter().enumerate() {
        for &(access, slot) in uses(i) {
            if access.writes() && start.contains(slot as usize) {
                let key = keys.info(slot).map_or("?", |k| &*k.name);
                diags.push(Diagnostic::node(
                    name,
                    node,
                    format!(
                        "{} `{key}`, an input of this plan; the caller sets inputs, so nothing in the plan may change \
                         them (engrave a new key instead)",
                        if access == Access::Erased { "erases" } else { "writes" }
                    ),
                ));
            }
        }
    }

    let order = topo_order(graph);
    let flow = Flow::new(graph, &order);
    let data = Data {
        uses: &uses,
        keys: keys.len(),
        partial: &partial,
        owners: &flow.idom,
        order: &order,
        kind: &kind,
        start: &start,
    };

    check_written_once(name, graph, &flow, &order, &kind, &partial, plan.choice_cases, &uses, keys, diags);

    let (seen, left) = data.available(graph, &flow, &kind);
    for &i in &order {
        if graph.is_terminal(i) {
            // The terminal can run after a failure anywhere, so nothing is
            // sure to be in the map: it may only read keys as `Option`.
            for &(access, slot) in uses(i) {
                if access.requires() {
                    let key = keys.info(slot).map_or("?", |k| &*k.name);
                    diags.push(Diagnostic::node(
                        name,
                        &graph.names[i],
                        format!(
                            "reads `{key}`, but the terminal can run after a failure anywhere, so no key is sure to \
                             be there (read it as an `Option`)"
                        ),
                    ));
                }
            }
            continue;
        }
        let is_join = kind(i) == Some(NodeKind::Join);
        for &(access, slot) in uses(i) {
            if !access.requires() {
                continue;
            }
            let Some(why) = data.misses(graph, &seen, &left, i, slot as usize) else {
                continue;
            };
            let verdict = data.verdict(graph, i, slot as usize, plan.choice_cases);
            let key = keys.info(slot).map_or("?", |k| &*k.name);
            let message = match (verdict, is_join) {
                (Verdict::Fine, _) => continue,
                (Verdict::Fails { case, why }, false) => {
                    let why = if why.is_empty() { "nothing on the way writes it".to_owned() } else { why };
                    format!("reads `{key}`, but when {case}, {why} (read it as an `Option` if it may be absent)")
                }
                (Verdict::Fails { case, why }, true) => format!(
                    "reads `{key}` in `on_path`, before the paths are merged, but when {case}, {why} (read it as \
                     an `Option`, or read it in a node after the join, which sees the merged map)"
                ),
                (verdict, false) => {
                    let why = if why.is_empty() { why } else { format!(": {why}") };
                    format!(
                        "reads `{key}`, but it is not written upstream on every path{why} ({}read it as an `Option` if \
                         it may be absent)",
                        verdict.stopped(plan.choice_cases)
                    )
                }
                (verdict, true) => format!(
                    "reads `{key}` in `on_path`, before the paths are merged, but {why} ({}read it as an `Option`, or \
                     read it in a node after the join, which sees the merged map)",
                    verdict.stopped(plan.choice_cases)
                ),
            };
            diags.push(Diagnostic::node(name, &graph.names[i], message));
        }
    }

    if plan.is_called() {
        check_end(name, plan, graph, shape, keys, &start, outputs, diags);
    }
}

/// A called plan ends once, with every output there. Its end is checked like
/// an ordinary node that every leaf links to and that reads every output: two
/// leaves that can run in one request must meet at a join first, and each
/// output must be engraved on every path to the end.
#[allow(clippy::too_many_arguments)]
fn check_end(
    name: &str,
    plan: &PlanConfig,
    graph: &PlanGraph,
    shape: &Shape<'_>,
    keys: &KeyTable,
    start: &FixedBitSet,
    outputs: &[(Arc<str>, Slot)],
    diags: &mut Vec<Diagnostic>,
) {
    let n = graph.names.len();
    let end = n;
    let mut with_end = graph.clone();
    with_end.names.push("the end".into());
    with_end.children.push(Vec::new());
    let leaves: Vec<usize> = (0..n).filter(|&i| graph.children[i].is_empty()).collect();
    for &leaf in &leaves {
        with_end.children[leaf].push((end, None));
    }
    with_end.parents.push(leaves);
    let kinds: Vec<Option<NodeKind>> = (0..=n)
        .map(|i| if i == end { Some(NodeKind::Module) } else { shape.kinds.get(i).copied().flatten() })
        .collect();
    let order = topo_order(&with_end);
    let flow = Flow::new(&with_end, &order);

    if with_end.parents[end].len() >= 2
        && let Some((p, q, d)) = flow.concurrent_parents(end, &kinds)
    {
        let what = match kinds.get(d).copied().flatten() {
            Some(NodeKind::Branch) => "branch",
            Some(NodeKind::MultiBranch) => "multibranch",
            _ => "fork",
        };
        diags.push(Diagnostic::plan(
            name,
            format!(
                "the paths ending at `{}` and `{}` can both run in one call (after {what} `{}`), but a called plan \
                 ends once, with one set of outputs: join them before the end",
                graph.names[p], graph.names[q], graph.names[d]
            ),
        ));
    }

    let read_outputs: Vec<(Access, Slot)> = outputs.iter().map(|&(_, slot)| (Access::Read, slot)).collect();
    let kind = |i: usize| kinds.get(i).copied().flatten();
    let partial = |i: usize| i != end && shape.partial.get(i).copied().unwrap_or(false);
    let uses = |i: usize| if i == end { &read_outputs[..] } else { shape.uses.get(i).map_or(&[][..], |u| &u[..]) };
    let data = Data {
        uses: &uses,
        keys: keys.len(),
        partial: &partial,
        owners: &flow.idom,
        order: &order,
        kind: &kind,
        start,
    };
    let (seen, left) = data.available(&with_end, &flow, &kind);
    for (key, slot) in outputs {
        let slot = *slot as usize;
        let Some(why) = data.misses(&with_end, &seen, &left, end, slot) else {
            continue;
        };
        let message = match data.verdict(&with_end, end, slot, plan.choice_cases) {
            Verdict::Fine => continue,
            Verdict::Fails { case, why } => {
                let why = if why.is_empty() { "nothing on the way engraves it".to_owned() } else { why };
                format!("output `{key}` may be missing at the end: when {case}, {why}")
            }
            verdict => {
                let why = if why.is_empty() { why } else { format!(": {why}") };
                format!(
                    "output `{key}` is not engraved on every path to the end{why} ({}engrave it on every path)",
                    verdict.stopped(plan.choice_cases)
                )
            }
        };
        diags.push(Diagnostic::plan(name, message));
    }
}

/// An engraved key is written once: no other write of it may come after
/// the engraving, or run in the same request and meet it at a join. Writes
/// on different arms of one branch never both run, and paths that never meet
/// never merge, so those are fine; so are writes before the engraving whose
/// value doesn't go round it to a join. A pair the quick rules flag is tried
/// again with each combination of the branch and multibranch choices around
/// it, up to the plan's `choice_cases`, and rejected only if one of them
/// really clashes.
#[allow(clippy::too_many_arguments)]
fn check_written_once<'s>(
    name: &str,
    graph: &PlanGraph,
    flow: &Flow<'_>,
    order: &[usize],
    kind: &dyn Fn(usize) -> Option<NodeKind>,
    partial: &dyn Fn(usize) -> bool,
    cap: usize,
    uses: &dyn Fn(usize) -> &'s [(Access, Slot)],
    keys: &KeyTable,
    diags: &mut Vec<Diagnostic>,
) {
    let n = graph.names.len();
    let kinds: Vec<Option<NodeKind>> = (0..n).map(kind).collect();
    // Each key's writers, in run order, with how they write it.
    let mut writers: Vec<Vec<(usize, Access)>> = vec![Vec::new(); keys.len()];
    for &i in order {
        if graph.is_terminal(i) {
            continue;
        }
        for &(access, slot) in uses(i) {
            if access.writes() && (slot as usize) < writers.len() {
                writers[slot as usize].push((i, access));
            }
        }
    }
    let at = |i: usize| order.iter().position(|&x| x == i).unwrap_or(usize::MAX);
    for (slot, list) in writers.iter().enumerate() {
        let key = keys.info(slot as Slot).map_or("?", |k| &*k.name);
        let mut reported = std::collections::BTreeSet::new();
        for &(e, access) in list {
            if access != Access::Engraved {
                continue;
            }
            for &(w, how) in list {
                if w == e || reported.contains(&(e.min(w), e.max(w))) {
                    continue;
                }
                let Some(found) = clash(graph, flow, &flow.idom, order, &kinds, partial, e, w) else {
                    continue;
                };
                // Confirm it with each combination of the choices around the
                // two writes: the quick rules can't tell when the same choice
                // keeps them apart.
                let mut around = flow.reach[e].clone();
                around.union_with(&flow.reach[w]);
                let verdict = match cap {
                    0 => Verdict::Off,
                    cap => {
                        // A case fixes which paths each partial join continues
                        // with, so it merges them like any join.
                        let focus = |case: &PlanGraph| case.leading_to_any(&around);
                        each_case(graph, order, kind, Some(partial), &focus, cap, &mut |case, kind| {
                            let case_flow = Flow::new(case, order);
                            let case_kinds: Vec<Option<NodeKind>> = (0..n).map(kind).collect();
                            clash(case, &case_flow, &flow.idom, order, &case_kinds, &|_| false, e, w)
                                .map(|_| String::new())
                        })
                    }
                };
                if matches!(verdict, Verdict::Fine) {
                    continue;
                }
                reported.insert((e.min(w), e.max(w)));
                let verb = if how == Access::Erased { "erases" } else { "writes" };
                let fix =
                    format!("{}make every write of it `tentative`, or engrave it only once", verdict.stopped(cap));
                let (at_node, message) = match found {
                    Clash::After => (w, format!("{verb} `{key}` after `{}` engraved it ({fix})", graph.names[e])),
                    Clash::Round(meets) => (
                        w,
                        format!(
                            "{verb} `{key}` before `{}` engraves it, and its value also goes round `{}` to meet the \
                             engraved one at `{}` ({fix})",
                            graph.names[e], graph.names[e], graph.names[meets]
                        ),
                    ),
                    Clash::Together(meets) => {
                        // Reported at the other writer; between two
                        // engravings, at the later one.
                        let (at_node, engraver) =
                            if how == Access::Engraved && at(w) < at(e) { (e, w) } else { (w, e) };
                        (
                            at_node,
                            format!(
                                "{verb} `{key}`, which `{}` engraves; both can run in one request, and their paths \
                                 meet at `{}` ({fix})",
                                graph.names[engraver], graph.names[meets]
                            ),
                        )
                    }
                };
                diags.push(Diagnostic::node(name, &graph.names[at_node], message));
            }
        }
    }
}

/// How another write of a key can clash with its engraving.
enum Clash {
    /// It comes after the engraving.
    After,
    /// Both can run in one request, and their paths meet at this node.
    Together(usize),
    /// It comes before, and its value also goes round the engraving to meet
    /// it at this node.
    Round(usize),
}

/// Whether `w`, another write of the key engraved at `e`, may clash with it
/// in `graph` (the whole plan, or what a case leaves of it). `owners` are
/// the joins' owners in the whole plan, where they merge at run time.
#[allow(clippy::too_many_arguments)]
fn clash(
    graph: &PlanGraph,
    flow: &Flow<'_>,
    owners: &[Option<usize>],
    order: &[usize],
    kinds: &[Option<NodeKind>],
    partial: &dyn Fn(usize) -> bool,
    e: usize,
    w: usize,
) -> Option<Clash> {
    let runs = &flow.reach[graph.root];
    if !runs.contains(e) || !runs.contains(w) {
        return None;
    }
    if flow.reach[w].contains(e) {
        return flow.bypass_meets(w, e, owners, order, kinds, partial).map(Clash::Round);
    }
    if flow.reach[e].contains(w) {
        return Some(Clash::After);
    }
    let meets = order.iter().copied().find(|&x| flow.reach[e].contains(x) && flow.reach[w].contains(x))?;
    flow.both_arrive(graph.root, e, w, usize::MAX, kinds)?;
    Some(Clash::Together(meets))
}

/// What trying every choice found for one read.
enum Verdict {
    /// Every case has the key.
    Fine,
    /// The first case found without it, and why.
    Fails { case: String, why: String },
    /// More cases than `choice_cases` allows.
    TooMany,
    /// Not tried (`choice_cases = 0`), or no choice comes before the read.
    Off,
}

impl Verdict {
    /// The clause a message carries when the cases weren't all tried.
    fn stopped(&self, cap: usize) -> String {
        match self {
            Verdict::TooMany => format!("stopped after `choice_cases` = {cap} cases of branch choices; raise it, or "),
            _ => String::new(),
        }
    }
}

/// What the data check knows about a plan, whichever arms a case keeps.
struct Data<'a> {
    uses: &'a dyn Fn(usize) -> &'a [(Access, Slot)],
    keys: usize,
    partial: &'a dyn Fn(usize) -> bool,
    /// Each join's owner in the whole plan: at run time a join merges against
    /// the map there, whichever arms ran.
    owners: &'a [Option<usize>],
    /// The whole plan's nodes in topological order; it holds for any case.
    order: &'a [usize],
    kind: &'a dyn Fn(usize) -> Option<NodeKind>,
    /// The keys in the map before the root runs: a called plan's inputs.
    start: &'a FixedBitSet,
}

impl Data<'_> {
    /// What trying each combination of choices says about node `i`'s
    /// required read of `slot`, which the quick rules rejected.
    fn verdict(&self, graph: &PlanGraph, i: usize, slot: usize, cap: usize) -> Verdict {
        match cap {
            0 => Verdict::Off,
            cap => match self.every_choice(graph, i, slot, cap) {
                // No choice before it: the rules above already said why.
                Verdict::Fails { case, .. } if case.is_empty() => Verdict::Off,
                verdict => verdict,
            },
        }
    }

    /// The keys surely in the map when each node runs, and after it.
    fn available(
        &self,
        graph: &PlanGraph,
        flow: &Flow<'_>,
        kind: &dyn Fn(usize) -> Option<NodeKind>,
    ) -> (Vec<FixedBitSet>, Vec<FixedBitSet>) {
        let n = graph.names.len();
        let meeting = Meeting { kind, partial: self.partial };
        let mut seen = vec![FixedBitSet::with_capacity(self.keys); n];
        let mut left = vec![FixedBitSet::with_capacity(self.keys); n];
        for &i in self.order {
            let parents = &graph.parents[i];
            let mut available = match self.owners.get(i).copied().flatten() {
                Some(d) if parents.len() >= 2 && kind(i) == Some(NodeKind::Join) => {
                    flow.meet(d, i, parents, &left, &meeting)
                }
                // A node that isn't a join gets one path, through any of its links.
                _ if parents.len() >= 2 => {
                    let mut a = left[parents[0]].clone();
                    for &p in &parents[1..] {
                        a.intersect_with(&left[p]);
                    }
                    a
                }
                _ => {
                    let mut a = FixedBitSet::with_capacity(self.keys);
                    for &p in parents {
                        a.union_with(&left[p]);
                    }
                    a
                }
            };
            if i == graph.root {
                available.union_with(self.start);
            }
            seen[i] = available.clone();
            // Only an engraving makes a key available. Nothing can change or
            // erase it afterwards: the written-once check rejects that.
            for &(access, slot) in (self.uses)(i) {
                if access.engraves() && (slot as usize) < self.keys {
                    available.insert(slot as usize);
                }
            }
            left[i] = available;
        }
        (seen, left)
    }

    /// Why node `i`'s required read of `slot` may find nothing (empty when there
    /// is nothing more to say), or `None` when it is sure to find it. A join
    /// reads in `on_path`, before the merge, on each path's map and on the
    /// map where the paths parted.
    fn misses(
        &self,
        graph: &PlanGraph,
        seen: &[FixedBitSet],
        left: &[FixedBitSet],
        i: usize,
        slot: usize,
    ) -> Option<String> {
        if (self.kind)(i) != Some(NodeKind::Join) {
            return (!seen[i].contains(slot)).then(|| self.explain(graph, left, i, slot));
        }
        if let Some(&p) = graph.parents[i].iter().find(|&&p| !left[p].contains(slot)) {
            return Some(format!("the path through `{}` doesn't have it", graph.names[p]));
        }
        match self.owners.get(i).copied().flatten() {
            Some(d) if !left[d].contains(slot) => Some(format!(
                "`merged` holds the map where the paths parted, at `{}`, which doesn't have it",
                graph.names[d]
            )),
            _ => None,
        }
    }

    /// Why `slot` isn't available at node `i`: walk back through single links
    /// to the meeting point where a path lacks it. Empty when the walk finds
    /// none.
    fn explain(&self, graph: &PlanGraph, left: &[FixedBitSet], i: usize, slot: usize) -> String {
        let mut cur = i;
        for _ in 0..graph.names.len() {
            match graph.parents[cur].as_slice() {
                [] => break,
                [p] => cur = *p,
                many => {
                    if let Some(&p) = many.iter().find(|&&p| !left[p].contains(slot)) {
                        return format!("the path through `{}` may not have it", graph.names[p]);
                    }
                    break;
                }
            }
        }
        String::new()
    }

    /// Try node `i`'s read of `slot` under each combination of the choices
    /// before it. A case fixes what some branches and multibranches pick: the
    /// arms they don't pick are cut, and so is whatever no longer runs. A
    /// multibranch with its arms picked runs them all, like a fork. Choices
    /// are fixed in topological order, and only those that still run and
    /// still lead to `i`: a branch inside an arm not taken adds no cases.
    /// When every choice before `i` is fixed, the rules above are checked on
    /// what is left. At most `cap` cases are tried.
    fn every_choice(&self, graph: &PlanGraph, i: usize, slot: usize, cap: usize) -> Verdict {
        each_case(graph, self.order, self.kind, None, &|case| case.leading_to(i), cap, &mut |case, kind| {
            if !case.leading_to(i).contains(i) {
                return None; // `i` doesn't run in this case
            }
            let flow = Flow::new(case, self.order);
            let (seen, left) = self.available(case, &flow, kind);
            self.misses(case, &seen, &left, i, slot)
        })
    }
}

/// Try each combination of the branch and multibranch choices that lead to
/// the nodes `focus` names, judging what each leaves of the plan. A case
/// fixes what some branches and multibranches pick: the arms they don't pick
/// are cut, and so is whatever no longer runs. A multibranch with its arms
/// picked runs them all, like a fork. Choices are fixed in topological
/// order, and only those that still run and still lead to `focus`. When
/// every such choice is fixed, `judge` says why the case fails, if it does.
/// At most `cap` cases are tried.
///
/// With `partial`, the partial joins it names are choices too: which of the
/// paths that arrive one continues with, any set of them but none. A case
/// keeps the links from those, and the join merges them like any join.
fn each_case(
    graph: &PlanGraph,
    order: &[usize],
    kind: &dyn Fn(usize) -> Option<NodeKind>,
    partial: Option<&dyn Fn(usize) -> bool>,
    focus: &dyn Fn(&PlanGraph) -> FixedBitSet,
    cap: usize,
    judge: &mut Judge<'_>,
) -> Verdict {
    let mut state = Cases {
        kept: graph.children.iter().map(|c| vec![true; c.len()]).collect(),
        fixed: vec![false; graph.names.len()],
        picks: Vec::new(),
        count: 0,
    };
    next_case(graph, order, kind, partial, focus, cap, judge, &mut state)
}

/// Why a case fails, given what it leaves of the plan and each node's kind
/// in it; `None` when it is fine.
type Judge<'j> = dyn FnMut(&PlanGraph, &dyn Fn(usize) -> Option<NodeKind>) -> Option<String> + 'j;

/// The choices fixed so far, and how many cases were judged.
struct Cases {
    kept: Vec<Vec<bool>>,
    fixed: Vec<bool>,
    picks: Vec<usize>,
    count: usize,
}

#[allow(clippy::too_many_arguments)]
fn next_case(
    graph: &PlanGraph,
    order: &[usize],
    kind: &dyn Fn(usize) -> Option<NodeKind>,
    partial: Option<&dyn Fn(usize) -> bool>,
    focus: &dyn Fn(&PlanGraph) -> FixedBitSet,
    cap: usize,
    judge: &mut Judge<'_>,
    st: &mut Cases,
) -> Verdict {
    let case = cut(graph, &st.kept);
    let leads = focus(&case);
    let splits = |c: usize| partial.is_some_and(|p| p(c)) && case.parents[c].len() >= 2;
    let next = order.iter().copied().find(|&c| {
        !st.fixed[c]
            && leads.contains(c)
            && (kind(c).is_some_and(NodeKind::is_branching) && !graph.children[c].is_empty() || splits(c))
    });
    let multi = |x: usize| kind(x) == Some(NodeKind::MultiBranch);
    let Some(c) = next else {
        st.count += 1;
        if st.count > cap {
            return Verdict::TooMany;
        }
        let fixed = &st.fixed;
        // A multibranch whose arms are picked runs them all, like a fork.
        let case_kind = |x: usize| if fixed[x] && multi(x) { Some(NodeKind::Module) } else { kind(x) };
        return match judge(&case, &case_kind) {
            None => Verdict::Fine,
            Some(why) => Verdict::Fails { case: describe(graph, &st.kept, &st.picks, &multi), why },
        };
    };
    if !kind(c).is_some_and(NodeKind::is_branching) {
        return next_paths(graph, order, kind, partial, focus, cap, judge, st, c, &case.parents[c]);
    }
    let arms = graph.children[c].len();
    let options: Box<dyn Iterator<Item = Vec<bool>>> = if kind(c) == Some(NodeKind::Branch) {
        Box::new((0..arms).map(move |a| (0..arms).map(|b| a == b).collect()))
    } else {
        // Every set of arms, none included. Past 63 arms, the cap stops it.
        let sets = if arms >= 64 { u64::MAX } else { (1u64 << arms) - 1 };
        Box::new((0..=sets).map(move |set| (0..arms).map(|b| b < 64 && set >> b & 1 == 1).collect()))
    };
    st.fixed[c] = true;
    st.picks.push(c);
    let saved = st.kept[c].clone();
    let mut verdict = Verdict::Fine;
    for option in options {
        st.kept[c] = option;
        verdict = next_case(graph, order, kind, partial, focus, cap, judge, st);
        if !matches!(verdict, Verdict::Fine) {
            break;
        }
    }
    st.kept[c] = saved;
    st.picks.pop();
    st.fixed[c] = false;
    verdict
}

/// Try each set of the paths from `from` that the partial join `c` may
/// continue with, cutting the links from the others.
#[allow(clippy::too_many_arguments)]
fn next_paths(
    graph: &PlanGraph,
    order: &[usize],
    kind: &dyn Fn(usize) -> Option<NodeKind>,
    partial: Option<&dyn Fn(usize) -> bool>,
    focus: &dyn Fn(&PlanGraph) -> FixedBitSet,
    cap: usize,
    judge: &mut Judge<'_>,
    st: &mut Cases,
    c: usize,
    from: &[usize],
) -> Verdict {
    // Each incoming link, as (parent, its index among the parent's links).
    let links: Vec<(usize, usize)> =
        from.iter().filter_map(|&p| Some((p, graph.children[p].iter().position(|(x, _)| *x == c)?))).collect();
    let saved: Vec<Vec<bool>> = links.iter().map(|&(p, _)| st.kept[p].clone()).collect();
    st.fixed[c] = true;
    // Every set of the links, but none. Past 63 links, the cap stops it.
    let sets = if links.len() >= 64 { u64::MAX } else { (1u64 << links.len()) - 1 };
    let mut verdict = Verdict::Fine;
    for set in 1..=sets {
        for (b, &(p, at)) in links.iter().enumerate() {
            st.kept[p][at] = b < 64 && set >> b & 1 == 1;
        }
        verdict = next_case(graph, order, kind, partial, focus, cap, judge, st);
        if !matches!(verdict, Verdict::Fine) {
            break;
        }
    }
    for (&(p, _), kept) in links.iter().zip(saved) {
        st.kept[p] = kept;
    }
    st.fixed[c] = false;
    verdict
}

/// The plan with the links `kept` marks, less what the root no longer
/// reaches. Node indexes are unchanged; links keep their order.
fn cut(graph: &PlanGraph, kept: &[Vec<bool>]) -> PlanGraph {
    let n = graph.names.len();
    let mut runs = FixedBitSet::with_capacity(n);
    runs.insert(graph.root);
    let mut stack = vec![graph.root];
    while let Some(x) = stack.pop() {
        for ((c, _), &keep) in graph.children[x].iter().zip(&kept[x]) {
            if keep && !runs.put(*c) {
                stack.push(*c);
            }
        }
    }
    let children: Vec<Vec<(usize, Option<String>)>> = (0..n)
        .map(|x| {
            if !runs.contains(x) {
                return Vec::new();
            }
            graph.children[x].iter().zip(&kept[x]).filter(|&(_, &keep)| keep).map(|(edge, _)| edge.clone()).collect()
        })
        .collect();
    let parents = (0..n)
        .map(|x| {
            graph.parents[x]
                .iter()
                .copied()
                .filter(|&p| runs.contains(p) && children[p].iter().any(|(c, _)| *c == x))
                .collect()
        })
        .collect();
    PlanGraph { names: graph.names.clone(), children, parents, root: graph.root, terminal: graph.terminal }
}

impl PlanGraph {
    /// The nodes that run and can reach `i` through the links there are
    /// (`i` itself included, when it runs).
    fn leading_to(&self, i: usize) -> FixedBitSet {
        let mut target = FixedBitSet::with_capacity(self.names.len());
        target.insert(i);
        self.leading_to_any(&target)
    }

    /// The nodes that run and can reach any of `targets` (those of them that
    /// run included).
    fn leading_to_any(&self, targets: &FixedBitSet) -> FixedBitSet {
        let mut runs = FixedBitSet::with_capacity(self.names.len());
        runs.insert(self.root);
        let mut stack = vec![self.root];
        while let Some(x) = stack.pop() {
            for (c, _) in &self.children[x] {
                if !runs.put(*c) {
                    stack.push(*c);
                }
            }
        }
        let mut to_i = FixedBitSet::with_capacity(self.names.len());
        let mut stack: Vec<usize> = targets.ones().filter(|&t| runs.contains(t)).collect();
        for &t in &stack {
            to_i.insert(t);
        }
        while let Some(x) = stack.pop() {
            for &p in &self.parents[x] {
                if runs.contains(p) && !to_i.put(p) {
                    stack.push(p);
                }
            }
        }
        to_i
    }
}

/// "`route` picks `y`, then `mb` picks `a` and `b`": the choices a case fixed.
fn describe(graph: &PlanGraph, kept: &[Vec<bool>], picks: &[usize], multi: &dyn Fn(usize) -> bool) -> String {
    let named = |labels: &[&str]| -> String {
        let quoted: Vec<String> = labels.iter().map(|l| format!("`{l}`")).collect();
        match quoted.split_last() {
            Some((last, [])) => last.clone(),
            Some((last, rest)) => format!("{} and {last}", rest.join(", ")),
            None => String::new(),
        }
    };
    picks
        .iter()
        .map(|&c| {
            let labels: Vec<&str> = graph.children[c]
                .iter()
                .zip(&kept[c])
                .filter(|&(_, &keep)| keep)
                .map(|((_, label), _)| label.as_deref().unwrap_or_default())
                .collect();
            let node = &graph.names[c];
            match (multi(c), labels.len()) {
                (true, 0) => format!("`{node}` picks no arm"),
                (true, 1) => format!("`{node}` picks only {}", named(&labels)),
                _ => format!("`{node}` picks {}", named(&labels)),
            }
        })
        .collect::<Vec<_>>()
        .join(", then ")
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

/// What the data check knows where links meet.
struct Meeting<'a> {
    kind: &'a dyn Fn(usize) -> Option<NodeKind>,
    /// Partial joins: they may continue before every path arrives.
    partial: &'a dyn Fn(usize) -> bool,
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
    /// can.
    fn concurrent_parents(&self, i: usize, kinds: &[Option<NodeKind>]) -> Option<(usize, usize, usize)> {
        let parents = &self.graph.parents[i];
        for (a, &p) in parents.iter().enumerate() {
            for &q in &parents[a + 1..] {
                if let Some(d) = self.both_arrive(self.graph.root, p, q, i, kinds) {
                    return Some((p, q, d));
                }
            }
        }
        None
    }

    /// Whether paths through `p` and `q`, both reachable from `from`, can
    /// both arrive at `i` in one request, counting only routes that start at
    /// `from`; if so, the node after which they part. Let `d` be the nearest
    /// node every route from `from` to either of them passes through. After a
    /// fork or multibranch, both run. After a branch, one arm runs: through
    /// different arms they can't both arrive, and through a shared arm the
    /// question repeats inside that arm, where a nested branch can still keep
    /// them apart.
    fn both_arrive(&self, from: usize, p: usize, q: usize, i: usize, kinds: &[Option<NodeKind>]) -> Option<usize> {
        let d = self.common_dominator_from(from, p, q)?;
        if kinds.get(d).copied().flatten() != Some(NodeKind::Branch) {
            return Some(d);
        }
        let (ap, aq) = (self.arms(d, p, i), self.arms(d, q, i));
        ap.iter().filter(|c| aq.contains(c) && **c != i).find_map(|&c| self.both_arrive(c, p, q, i, kinds))
    }

    /// Where a value written at `w`, which reaches `e`, can also go round `e`
    /// and arrive at a join in the same request as `e`'s own value, as a
    /// change: the first join reachable from `e` whose owner comes before
    /// `w`, where a path that may bring `e`'s value and a path that may still
    /// hold `w`'s can both arrive. `e` may run by routes that don't pass `w`,
    /// so every route from the root counts.
    fn bypass_meets(
        &self,
        w: usize,
        e: usize,
        owners: &[Option<usize>],
        order: &[usize],
        kinds: &[Option<NodeKind>],
        partial: &dyn Fn(usize) -> bool,
    ) -> Option<usize> {
        let n = self.graph.names.len();
        let kind = |x: usize| kinds.get(x).copied().flatten();
        let before = |a: usize, b: usize| a != b && self.reach[a].contains(b);
        let owner = |x: usize| (kind(x) == Some(NodeKind::Join)).then(|| owners.get(x).copied().flatten()).flatten();
        // The nodes whose map may still hold `w`'s value: `e` replaces it,
        // but a join may continue without `e`'s path, when a branch sends
        // that path elsewhere or a partial join is done before it arrives.
        let mut holds = FixedBitSet::with_capacity(n);
        holds.insert(w);
        for &x in order {
            if x == w || x == e || !self.reach[w].contains(x) {
                continue;
            }
            let from_parent = self.graph.parents[x].iter().any(|&p| holds.contains(p));
            let held = match owner(x) {
                // Joins merge against the map at their owner. A value
                // written after it arrives as a change, and goes on.
                Some(o) if before(o, w) => from_parent,
                // Written at or before the owner, it is in that map, unless
                // `e`'s change replaces it there: always, at a join that
                // waits for `e`'s path when it surely comes.
                Some(o) => {
                    let base = holds.contains(o);
                    let replaced = !partial(x) && before(o, e) && {
                        let via: Vec<usize> =
                            self.graph.parents[x].iter().copied().filter(|&p| self.reach[e].contains(p)).collect();
                        self.sure_to_reach(e, x, &via, &kind, partial, &mut vec![None; n])
                    };
                    base && !replaced
                }
                None => from_parent,
            };
            holds.set(x, held);
        }
        order.iter().copied().find(|&i| {
            // The join merges against the map where its paths part, at its
            // owner: a value written there or before it is no change.
            let after_parting = owner(i).is_some_and(|d| before(d, w));
            after_parting && self.reach[e].contains(i) && {
                let parents = &self.graph.parents[i];
                parents.iter().any(|&p| {
                    self.reach[e].contains(p)
                        && parents.iter().any(|&q| {
                            q != p && holds.contains(q) && self.both_arrive(self.graph.root, p, q, i, kinds).is_some()
                        })
                })
            }
        })
    }

    /// Whether a path starting at `from` arrives at `i` through a link from
    /// one of `via`, whatever the branches and multibranches on the way
    /// choose. A path that reaches a node `dropped` names may go no further.
    fn sure_to_reach(
        &self,
        from: usize,
        i: usize,
        via: &[usize],
        kind: &dyn Fn(usize) -> Option<NodeKind>,
        dropped: &dyn Fn(usize) -> bool,
        memo: &mut Vec<Option<bool>>,
    ) -> bool {
        if let Some(known) = memo[from] {
            return known;
        }
        let children = &self.graph.children[from];
        let gets_there = |c: usize, memo: &mut Vec<Option<bool>>| {
            if c == i { via.contains(&from) } else { !dropped(c) && self.sure_to_reach(c, i, via, kind, dropped, memo) }
        };
        let sure = match kind(from) {
            // It may choose no arm.
            Some(NodeKind::MultiBranch) => false,
            // It may choose any arm: each must get there.
            Some(NodeKind::Branch) => !children.is_empty() && children.iter().all(|(c, _)| gets_there(*c, memo)),
            // Every child runs: one getting there is enough.
            _ => children.iter().any(|(c, _)| gets_there(*c, memo)),
        };
        memo[from] = Some(sure);
        sure
    }

    /// The nearest node that every route from `from` to `p`, and every route
    /// from `from` to `q`, passes through (`from` itself at the latest).
    fn common_dominator_from(&self, from: usize, p: usize, q: usize) -> Option<usize> {
        if from == self.graph.root {
            return self.common_dominator(&[p, q]);
        }
        let nodes: Vec<usize> = self.reach[from].ones().collect();
        let mut g = petgraph::graph::DiGraph::<(), ()>::new();
        let ids: std::collections::HashMap<usize, petgraph::graph::NodeIndex> =
            nodes.iter().map(|&n| (n, g.add_node(()))).collect();
        for &n in &nodes {
            for (c, _) in &self.graph.children[n] {
                if let (Some(&a), Some(&b)) = (ids.get(&n), ids.get(c)) {
                    g.add_edge(a, b, ());
                }
            }
        }
        let doms = petgraph::algo::dominators::simple_fast(&g, *ids.get(&from)?);
        // Nodes were added in `nodes` order, so a node's index finds it there.
        let chain = |x: usize| -> Vec<usize> {
            ids.get(&x)
                .and_then(|&id| doms.dominators(id))
                .map(|it| it.filter_map(|d| nodes.get(d.index()).copied()).collect())
                .unwrap_or_default()
        };
        let (cp, cq) = (chain(p), chain(q));
        cp.into_iter().find(|d| cq.contains(d))
    }

    /// The keys available at join `i`, whose incoming links `parents` are all
    /// dominated by `d`: what every request that gets there holds, by the
    /// merge rules.
    ///
    /// Each link is placed by which of `d`'s arms lead to it. Then:
    /// - after a fork, a path may arrive through every link, and they are
    ///   merged;
    /// - after a multibranch, any set of arms may run: each arm alone must
    ///   give the key (with no arm, `i` doesn't run);
    /// - after a branch, one arm runs: the links each arm leads to are merged,
    ///   and a key must be there whichever arm runs;
    /// - a partial join may continue on any one path: each link must bring it.
    ///
    /// Merging, per key, relies on the written-once check: an available key
    /// was engraved, and nothing that reaches the join with it can change or
    /// erase it, or bring another value to merge. So a key there before `d`
    /// stays. Otherwise a path that arrives without it brings no change to
    /// it; whenever one does, a path with it must be sure to arrive too, from
    /// a node that has then surely run. (A path can stop on the way, at a
    /// multibranch that chooses no arm or a branch arm leading elsewhere.)
    fn meet(
        &self,
        d: usize,
        i: usize,
        parents: &[usize],
        available_out: &[FixedBitSet],
        m: &Meeting<'_>,
    ) -> FixedBitSet {
        if let [only] = parents {
            return available_out[*only].clone();
        }
        // Each link, with the arms of `d` that lead to it.
        let links: Vec<(Vec<usize>, usize)> = parents
            .iter()
            .map(|&p| {
                let arms = if p == d {
                    vec![i] // a link straight out of `d`: an arm of its own
                } else {
                    self.graph.children[d].iter().map(|(c, _)| *c).filter(|c| self.reach[*c].contains(p)).collect()
                };
                (arms, p)
            })
            .collect();
        let keys = available_out[d].len();
        let nodes = self.graph.names.len();
        let intersect = |sets: Vec<FixedBitSet>| {
            let mut it = sets.into_iter();
            let mut acc = it.next().unwrap_or_else(|| FixedBitSet::with_capacity(keys));
            for s in it {
                acc.intersect_with(&s);
            }
            acc
        };
        // Per link: the keys there at its end.
        let ends: Vec<&FixedBitSet> = links.iter().map(|&(_, p)| &available_out[p]).collect();
        // The nodes that have surely run when a path arrives through a link:
        // those dominating it, after `d`.
        let ran = |g: usize| -> Vec<usize> {
            let mut x = links[g].1;
            let mut chain = Vec::new();
            while x != d {
                chain.push(x);
                match self.idom.get(x).copied().flatten() {
                    Some(up) => x = up,
                    None => break,
                }
            }
            chain
        };
        // `started`: the node known to have run at the start, `d` itself after
        // a fork or the chosen arm after a branch; `None` when it isn't known
        // which ran.
        // A key there before `d` stays: the written-once check leaves nothing
        // after it that could change it. Otherwise a path that arrives
        // without it brings no change, so whenever one does, a path with it
        // must be sure to arrive too, from a node that has then surely run.
        // `started` is the node known to have run at the start: `d` itself
        // after a fork, or the chosen arm after a branch.
        let merge = |members: &[usize], started: usize| {
            let mut out = FixedBitSet::with_capacity(keys);
            for key in 0..keys {
                let brought = available_out[d].contains(key) || {
                    let with: Vec<usize> =
                        members.iter().filter(|&&g| ends[g].contains(key)).map(|&g| links[g].1).collect();
                    members.iter().all(|&g| {
                        ends[g].contains(key)
                            || ran(g)
                                .into_iter()
                                .chain(Some(started).filter(|&x| x != i))
                                .any(|x| self.sure_to_reach(x, i, &with, m.kind, &|_| false, &mut vec![None; nodes]))
                    })
                };
                out.set(key, brought);
            }
            out
        };
        let all: Vec<usize> = (0..links.len()).collect();
        let mut per_arm = Vec::new();
        for (arm, _) in &self.graph.children[d] {
            let members: Vec<usize> = all.iter().copied().filter(|&g| links[g].0.contains(arm)).collect();
            if !members.is_empty() {
                per_arm.push(merge(&members, *arm));
            }
        }
        // A partial join may continue on any one of the paths that arrive:
        // each must bring the key.
        if (m.partial)(i) {
            return intersect(ends.iter().map(|&e| e.clone()).collect());
        }
        match (m.kind)(d) {
            Some(NodeKind::Branch) => intersect(per_arm),
            // Any set of arms: each alone covers what must arrive, since an arm
            // that ran on its own still runs among others. With none, `i`
            // doesn't run.
            Some(NodeKind::MultiBranch) => intersect(per_arm),
            _ => merge(&all, d),
        }
    }
}
