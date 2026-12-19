//! Plan configuration, validation and compilation.
//!
//! Plans are TOML. Each one is checked and compiled once when it is loaded;
//! a plan that fails any check is rejected as a whole, with every problem
//! reported at once.
//!
//! * [`check_structure`] runs the graph rules alone and needs no modules. The
//!   `forkline-plan check` CLI uses it.
//! * [`compile`] runs every check against a [`Registry`](forkline_core::Registry),
//!   builds the modules and returns a [`CompiledPlan`] ready to execute.

#![forbid(unsafe_code)]

mod compile;
mod config;
mod describe;
mod diagnostic;
mod draw;
mod graph;

pub use compile::{
    CallNode, CallOutput, CompiledNode, CompiledPlan, Edge, ForEach, KeyInfo, KeyTable, NodeId, compile, compile_all,
    compile_all_with, compile_in, compile_with,
};
pub use config::{ConfigError, Link, NodeConfig, OnConflict, OnError, PlanConfig, PlansFile, parse_link};
pub use describe::{
    ContractKey, DescribeOptions, EdgeDescription, KeyLineage, NodeDescription, PlanDescription, describe,
    short_type_name,
};
pub use diagnostic::{Diagnostic, Diagnostics};
pub use draw::{
    GraphEdge, GraphKind, GraphNode, GraphView, Layout, Placed, Routed, layout, to_dot, to_mermaid, to_svg,
};
pub use graph::{PlanGraph, check_structure};
