//! Graph facts the executor needs, computed once per plan load.

use forkline_core::{FixedBitSet, KeySpec, NodeKind, RequestMap};
use forkline_plan::{CompiledPlan, NodeId};
use petgraph::algo::{dominators, toposort};
use petgraph::graph::{DiGraph, NodeIndex};

/// A compiled plan plus the facts the executor looks up per request.
#[derive(Debug)]
pub struct ExecPlan {
    /// The validated plan.
    pub compiled: CompiledPlan,
    /// `reach[n]`: the nodes reachable from `n` (not including `n`).
    pub(crate) reach: Vec<FixedBitSet>,
    /// For each join, its owning divergence node (immediate dominator).
    pub(crate) owner: Vec<Option<NodeId>>,
    /// For each divergence node, how many joins it owns. Only a node that
    /// owns a join saves a base map, and each of its joins takes the base
    /// when its first path arrives: the last one takes it away.
    pub(crate) owned_joins: Vec<u32>,
    /// For each join, the nodes every route from which goes into it: a path
    /// there exists only to reach the join, so the join's `Done` cancels it.
    /// Empty for other nodes.
    pub(crate) only_to: Vec<FixedBitSet>,
    /// For each node, the slots it engraves, with each one's index in its
    /// contract.
    pub(crate) engraved: Vec<Box<[(forkline_core::Slot, usize)]>>,
    /// The encode node.
    pub(crate) encode: Option<NodeId>,
    /// Metric handles.
    pub(crate) metrics: std::sync::Arc<crate::metrics_handles::PlanMetrics>,
    /// The engine's slow-poll setting.
    pub(crate) slow: std::sync::Arc<crate::slow_poll::SlowPoll>,
    /// For each `call` or `for_each` node, the plan it runs, from the same
    /// snapshot; `None` for other nodes.
    pub(crate) callees: Vec<Option<std::sync::Arc<ExecPlan>>>,
}

impl ExecPlan {
    /// Analyse a compiled plan. Validation guarantees the graph is a DAG
    /// rooted at `compiled.root`.
    pub fn new(compiled: CompiledPlan) -> Self {
        let n = compiled.nodes.len();
        let mut g = DiGraph::<(), ()>::with_capacity(n, n);
        let ids: Vec<NodeIndex> = (0..n).map(|_| g.add_node(())).collect();
        for (from, node) in compiled.nodes.iter().enumerate() {
            for edge in &node.children {
                if let (Some(&a), Some(&b)) = (ids.get(from), ids.get(edge.to)) {
                    g.add_edge(a, b, ());
                }
            }
        }

        let mut reach = vec![FixedBitSet::with_capacity(n); n];
        let order = toposort(&g, None).unwrap_or_default();
        let mut only_to = vec![FixedBitSet::new(); n];
        for (j, node) in compiled.nodes.iter().enumerate() {
            if node.kind() != NodeKind::Join {
                continue;
            }
            let mut only = FixedBitSet::with_capacity(n);
            only.insert(j);
            for idx in order.iter().rev() {
                let i = idx.index();
                let children = &compiled.nodes[i].children;
                if i != j && !children.is_empty() && children.iter().all(|e| only.contains(e.to)) {
                    only.insert(i);
                }
            }
            only_to[j] = only;
        }
        {
            for idx in order.into_iter().rev() {
                let i = idx.index();
                let mut bits = FixedBitSet::with_capacity(n);
                for edge in &compiled.nodes[i].children {
                    bits.insert(edge.to);
                    bits.union_with(&reach[edge.to]);
                }
                reach[i] = bits;
            }
        }

        let mut owner = vec![None; n];
        if let Some(&root) = ids.get(compiled.root) {
            let doms = dominators::simple_fast(&g, root);
            for (i, node) in compiled.nodes.iter().enumerate() {
                if node.kind() == NodeKind::Join {
                    owner[i] = doms.immediate_dominator(ids[i]).map(NodeIndex::index);
                }
            }
        }

        let mut owned_joins = vec![0_u32; n];
        for &o in owner.iter().flatten() {
            owned_joins[o] += 1;
        }
        let encode = compiled.nodes.iter().position(|node| node.kind() == NodeKind::Encode);
        let names: Vec<&str> = compiled.nodes.iter().map(|n| &*n.name).collect();
        let metrics = std::sync::Arc::new(crate::metrics_handles::PlanMetrics::new(&compiled.name, &names));
        let slow = std::sync::Arc::new(crate::slow_poll::SlowPoll::new(Some(crate::slow_poll::DEFAULT_SLOW_POLL)));
        let engraved = compiled
            .nodes
            .iter()
            .map(|node| {
                node.contract
                    .iter()
                    .zip(node.slots.iter())
                    .enumerate()
                    .filter(|(_, (spec, _))| spec.access.engraves())
                    .map(|(k, (_, &slot))| (slot, k))
                    .collect()
            })
            .collect();
        let callees = vec![None; n];
        Self { compiled, reach, owner, owned_joins, only_to, engraved, encode, metrics, slow, callees }
    }

    /// Point each `call` and `for_each` node at the plan it runs. `plans`
    /// must hold every plan this one calls.
    pub(crate) fn with_callees(mut self, plans: &std::collections::BTreeMap<String, std::sync::Arc<ExecPlan>>) -> Self {
        self.callees = self
            .compiled
            .nodes
            .iter()
            .map(|node| node.call.as_ref().and_then(|c| plans.get(&*c.plan).cloned()))
            .collect();
        self
    }

    /// Share an engine's slow-poll setting.
    pub(crate) fn with_slow_poll(mut self, slow: std::sync::Arc<crate::slow_poll::SlowPoll>) -> Self {
        self.slow = slow;
        self
    }

    /// The first key `node` engraves that `map` doesn't hold.
    pub(crate) fn missing_engraving(&self, node: NodeId, map: &RequestMap) -> Option<&'static KeySpec> {
        let engraved = self.engraved.get(node)?;
        let &(_, k) = engraved.iter().find(|&&(slot, _)| !map.contains(slot))?;
        self.compiled.node(node)?.contract.get(k)
    }

    /// True when `to` is reachable from `from`.
    pub(crate) fn reaches(&self, from: NodeId, to: NodeId) -> bool {
        self.reach.get(from).is_some_and(|bits| bits.contains(to))
    }

    /// True when a path at `node` can still produce the reply, or for a
    /// called plan, end it: every path of a called plan can.
    pub(crate) fn leads_to_encode(&self, node: NodeId) -> bool {
        self.compiled.is_called() || self.encode.is_some_and(|e| e == node || self.reaches(node, e))
    }
}
