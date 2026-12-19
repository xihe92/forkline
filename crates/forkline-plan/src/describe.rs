//! A plan described as data: its nodes, links, contracts and key lineage.
//!
//! The admin server sends it as JSON and draws the plan graph from it; the
//! `graph` commands print it. Type names come from
//! [`std::any::type_name`], whose output Rust doesn't promise to keep
//! stable: they are for people to read, not for tools to match on.

use std::collections::BTreeMap;

use forkline_core::{Access, NodeKind};
use serde::Serialize;

use crate::compile::CompiledPlan;
use crate::config::OnConflict;

/// One plan, described.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct PlanDescription {
    /// Plan name.
    pub name: String,
    /// Per-request time budget, in milliseconds.
    pub time_budget_ms: u64,
    /// What a join does with a conflict: `"error"` or `"drop"`.
    pub on_conflict: &'static str,
    /// The node every run starts at: the decode node of a served plan.
    pub root: String,
    /// The node that answers a failed request; `null` for a called plan.
    pub terminal: Option<String>,
    /// A called plan's inputs, set by the caller.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub inputs: Vec<String>,
    /// A called plan's outputs, handed back to the caller.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub outputs: Vec<String>,
    /// Every node, in name order.
    pub nodes: Vec<NodeDescription>,
    /// Every link, in the plan's order per source node.
    pub edges: Vec<EdgeDescription>,
    /// Every key the plan uses: its type, and the nodes that write, erase
    /// and read it.
    pub keys: Vec<KeyLineage>,
    /// Leaves other than the encode node and the terminal: paths that keep
    /// running after the reply. A called plan has none: every leaf ends it.
    pub detached: Vec<String>,
    /// Load-time warnings, one sentence each.
    pub warnings: Vec<String>,
}

/// One node.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct NodeDescription {
    /// Node name.
    pub name: String,
    /// Registered module name, or `call <plan>` or `for_each <plan>`.
    pub module: String,
    /// `decode`, `module`, `branch`, `multibranch`, `join`, `encode` or `terminal`.
    pub kind: &'static str,
    /// Whether its paths run on their own tasks.
    pub spawn: bool,
    /// Services the module resolved while it was built.
    pub services: Vec<String>,
    /// Thread pools the module resolved while it was built.
    pub pools: Vec<String>,
    /// The keys it reads and writes.
    pub contract: Vec<ContractKey>,
    /// The node's `config` table, only when asked for: it can hold secrets.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub config: Option<toml::Value>,
}

/// One key of a node's contract.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ContractKey {
    /// The key's name in the plan.
    pub key: String,
    /// `read`, `read_optional` (`read k: Option<T>`), `engraved`,
    /// `tentative` or `erased`.
    pub access: &'static str,
    /// The value type, without module paths, e.g. `Vec<String>`.
    #[serde(rename = "type")]
    pub type_name: String,
    /// The value type in full, e.g. `alloc::vec::Vec<alloc::string::String>`.
    pub type_path: &'static str,
    /// The module's own name for the key, when the plan renames it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub module_key: Option<&'static str>,
}

/// One link.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct EdgeDescription {
    /// Source node.
    pub from: String,
    /// Target node.
    pub to: String,
    /// The label a branch or multibranch chooses it by.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
}

/// Who touches one key.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct KeyLineage {
    /// The key's name in the plan.
    pub key: String,
    /// The value type, without module paths.
    #[serde(rename = "type")]
    pub type_name: String,
    /// Nodes that declare it `engraved` or `tentative`.
    pub written_by: Vec<String>,
    /// Nodes that declare it `erased`.
    pub erased_by: Vec<String>,
    /// Nodes that declare it `read`.
    pub read_by: Vec<String>,
}

/// How to describe a plan.
#[derive(Clone, Copy, Debug, Default)]
pub struct DescribeOptions {
    /// Include each node's `config` table.
    pub show_config: bool,
}

/// Describe a compiled plan.
pub fn describe(plan: &CompiledPlan, options: DescribeOptions) -> PlanDescription {
    let name_of = |id: usize| plan.node(id).map_or_else(String::new, |n| n.name.to_string());
    let mut lineage: BTreeMap<String, KeyLineage> = BTreeMap::new();
    let mut nodes = Vec::with_capacity(plan.nodes.len());
    let mut edges = Vec::new();
    let mut detached = Vec::new();
    for (id, node) in plan.nodes.iter().enumerate() {
        let mut contract = Vec::with_capacity(node.contract.len());
        if let Some(call) = &node.call {
            for (key, slot, access) in call_keys(plan, call) {
                let Some(info) = plan.keys.info(slot) else { continue };
                let entry = lineage.entry(key.clone()).or_insert_with(|| KeyLineage {
                    key: key.clone(),
                    type_name: short_type_name(info.type_name),
                    written_by: Vec::new(),
                    erased_by: Vec::new(),
                    read_by: Vec::new(),
                });
                let me = node.name.to_string();
                if access == Access::Engraved {
                    entry.written_by.push(me)
                } else {
                    entry.read_by.push(me)
                }
                contract.push(ContractKey {
                    module_key: None,
                    key,
                    access: access_name(access),
                    type_name: short_type_name(info.type_name),
                    type_path: info.type_name,
                });
            }
        }
        for (spec, &slot) in node.contract.iter().zip(node.slots.iter()) {
            let key = plan.keys.info(slot).map_or(spec.name, |k| &*k.name).to_owned();
            let type_path = (spec.type_name)();
            let entry = lineage.entry(key.clone()).or_insert_with(|| KeyLineage {
                key: key.clone(),
                type_name: short_type_name(type_path),
                written_by: Vec::new(),
                erased_by: Vec::new(),
                read_by: Vec::new(),
            });
            let me = node.name.to_string();
            match spec.access {
                Access::Engraved | Access::Tentative => entry.written_by.push(me),
                Access::Erased => entry.erased_by.push(me),
                Access::Read | Access::ReadOpt => entry.read_by.push(me),
            }
            contract.push(ContractKey {
                module_key: (key != spec.name).then_some(spec.name),
                key,
                access: access_name(spec.access),
                type_name: short_type_name(type_path),
                type_path,
            });
        }
        for edge in &node.children {
            edges.push(EdgeDescription {
                from: node.name.to_string(),
                to: name_of(edge.to),
                label: edge.label.as_deref().map(str::to_owned),
            });
        }
        let kind = node.kind();
        if node.children.is_empty() && kind != NodeKind::Encode && Some(id) != plan.terminal && !plan.is_called() {
            detached.push(node.name.to_string());
        }
        nodes.push(NodeDescription {
            name: node.name.to_string(),
            module: node.module.to_string(),
            kind: kind.as_str(),
            spawn: node.spawn,
            services: node.resolved.services.clone(),
            pools: node.resolved.pools.clone(),
            contract,
            config: if options.show_config { node.config.clone() } else { None },
        });
    }
    PlanDescription {
        name: plan.name.to_string(),
        time_budget_ms: u64::try_from(plan.time_budget.as_millis()).unwrap_or(u64::MAX),
        on_conflict: match plan.on_conflict {
            OnConflict::Error => "error",
            OnConflict::Drop => "drop",
        },
        root: name_of(plan.root),
        terminal: plan.terminal.map(name_of),
        inputs: plan.inputs.iter().map(|(k, _)| k.to_string()).collect(),
        outputs: plan.outputs.iter().map(|(k, _)| k.to_string()).collect(),
        nodes,
        edges,
        keys: lineage.into_values().collect(),
        detached,
        warnings: plan.warnings.iter().map(|w| w.message.clone()).collect(),
    }
}

/// The keys a `call` or `for_each` node passes and receives, in this plan:
/// read for what it passes, engraved for what it receives.
fn call_keys(plan: &CompiledPlan, call: &crate::compile::CallNode) -> Vec<(String, forkline_core::Slot, Access)> {
    let name = |slot| plan.keys.info(slot).map_or_else(String::new, |k| k.name.to_string());
    let mut keys = Vec::new();
    if let Some(each) = &call.each {
        keys.push((name(each.list), each.list, Access::Read));
    }
    keys.extend(call.inputs.iter().map(|&(_, slot)| (name(slot), slot, Access::Read)));
    keys.extend(call.outputs.iter().map(|o| (name(o.to), o.to, Access::Engraved)));
    if let Some(slot) = call.each.as_ref().and_then(|e| e.failed) {
        keys.push((name(slot), slot, Access::Engraved));
    }
    keys
}

fn access_name(access: Access) -> &'static str {
    match access {
        Access::Read => "read",
        Access::ReadOpt => "read_optional",
        Access::Engraved => "engraved",
        Access::Tentative => "tentative",
        Access::Erased => "erased",
    }
}

/// A type name without module paths: `alloc::vec::Vec<my_app::Order>` becomes
/// `Vec<Order>`.
pub fn short_type_name(full: &str) -> String {
    let mut out = String::with_capacity(full.len());
    let mut word = String::new();
    let flush = |word: &mut String, out: &mut String| {
        out.push_str(word.rsplit("::").next().unwrap_or(word));
        word.clear();
    };
    for c in full.chars() {
        if c.is_alphanumeric() || c == '_' || c == ':' {
            word.push(c);
        } else {
            flush(&mut word, &mut out);
            out.push(c);
        }
    }
    flush(&mut word, &mut out);
    out
}

#[cfg(test)]
mod tests {
    use super::short_type_name;

    #[test]
    fn type_names_lose_their_module_paths() {
        assert_eq!(short_type_name("alloc::vec::Vec<alloc::string::String>"), "Vec<String>");
        assert_eq!(short_type_name("u64"), "u64");
        assert_eq!(short_type_name("core::option::Option<(my_app::orders::Order, &str)>"), "Option<(Order, &str)>");
        assert_eq!(short_type_name("[u8; 4]"), "[u8; 4]");
    }
}
