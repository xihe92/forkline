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
    /// The decode node.
    pub root: String,
    /// The node that answers a failed request.
    pub terminal: String,
    /// Every node, in name order.
    pub nodes: Vec<NodeDescription>,
    /// Every link, in the plan's order per source node.
    pub edges: Vec<EdgeDescription>,
    /// Every key the plan uses: its type, and the nodes that write, remove
    /// and read it.
    pub keys: Vec<KeyLineage>,
    /// Leaves other than the encode node and the terminal: paths that keep
    /// running after the reply.
    pub detached: Vec<String>,
    /// Load-time warnings, one sentence each.
    pub warnings: Vec<String>,
}

/// One node.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct NodeDescription {
    /// Node name.
    pub name: String,
    /// Registered module name.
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
    /// `in`, `opt`, `out`, `inout`, `unset`, `optunset`, `outunset` or
    /// `inoutunset`.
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
    /// Nodes with `out`, `inout`, `outunset` or `inoutunset` access.
    pub written_by: Vec<String>,
    /// Nodes with `unset`, `optunset`, `outunset` or `inoutunset` access.
    pub removed_by: Vec<String>,
    /// Nodes with `in`, `opt`, `inout`, `optunset` or `inoutunset` access.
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
        for (spec, &slot) in node.contract.iter().zip(node.slots.iter()) {
            let key = plan.keys.info(slot).map_or(spec.name, |k| &*k.name).to_owned();
            let type_path = (spec.type_name)();
            let entry = lineage.entry(key.clone()).or_insert_with(|| KeyLineage {
                key: key.clone(),
                type_name: short_type_name(type_path),
                written_by: Vec::new(),
                removed_by: Vec::new(),
                read_by: Vec::new(),
            });
            let me = node.name.to_string();
            match spec.access {
                Access::Out => entry.written_by.push(me),
                Access::InOut => {
                    entry.written_by.push(me.clone());
                    entry.read_by.push(me);
                }
                Access::Unset => entry.removed_by.push(me),
                Access::OptUnset => {
                    entry.read_by.push(me.clone());
                    entry.removed_by.push(me);
                }
                Access::OutUnset => {
                    entry.written_by.push(me.clone());
                    entry.removed_by.push(me);
                }
                Access::InOutUnset => {
                    entry.written_by.push(me.clone());
                    entry.read_by.push(me.clone());
                    entry.removed_by.push(me);
                }
                Access::In | Access::Opt => entry.read_by.push(me),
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
        if node.children.is_empty() && kind != NodeKind::Encode && id != plan.terminal {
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
        terminal: name_of(plan.terminal),
        nodes,
        edges,
        keys: lineage.into_values().collect(),
        detached,
        warnings: plan.warnings.iter().map(|w| w.message.clone()).collect(),
    }
}

fn access_name(access: Access) -> &'static str {
    match access {
        Access::In => "in",
        Access::Opt => "opt",
        Access::Out => "out",
        Access::InOut => "inout",
        Access::Unset => "unset",
        Access::OptUnset => "optunset",
        Access::OutUnset => "outunset",
        Access::InOutUnset => "inoutunset",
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
