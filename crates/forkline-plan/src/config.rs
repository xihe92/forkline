//! The plans file format.
//!
//! ```toml
//! [plans.quote]
//! root = "decode"
//! terminal = "error"
//! time_budget_ms = 80
//! on_conflict = "error"
//! links = [
//!   "decode -> price", "decode -> route",
//!   "route -> standard : standard", "route -> express : express",
//!   "standard -> eta", "express -> eta",
//!   "price -> total", "eta -> total",
//!   "total -> reply",
//! ]
//!
//! [plans.quote.nodes]
//! decode   = { module = "OrderDecoder" }
//! price    = { module = "Pricing", config = { service = "prices" } }
//! standard = { module = "Shipping", config = { service = "shipping", speed = "standard" } }
//! eta      = { module = "Eta", rename = { days = "transit_days" } }
//! ```
//!
//! A plan with no `terminal` is a *called* plan: it starts with its
//! `inputs` in the map, hands its `outputs` back, and runs only from another
//! plan's `call` or `for_each` node.
//!
//! ```toml
//! [plans.price_item]
//! inputs  = ["item", "tier"]
//! outputs = ["line"]
//! root = "stock"
//! links = ["stock -> priced : stock", "stock -> backorder : backorder"]
//!
//! [plans.price_cart.nodes]
//! each = { for_each = "items", as = "item", plan = "price_item",
//!          inputs = { tier = "tier" }, outputs = { line = "lines" }, concurrency = 8 }
//! ```

use std::collections::BTreeMap;
use std::path::Path;

use serde::Deserialize;

/// A whole plans file.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlansFile {
    /// Plans by name.
    #[serde(default)]
    pub plans: BTreeMap<String, PlanConfig>,
}

/// A plans file could not be read or parsed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ConfigError {
    /// The file could not be read.
    #[error("cannot read {path}: {source}")]
    Io {
        /// File path.
        path: String,
        /// Underlying error.
        source: std::io::Error,
    },
    /// The TOML is malformed or does not match the format.
    #[error("{origin}: {message}")]
    Parse {
        /// File path, or `<string>`.
        origin: String,
        /// Parser message, with line and column.
        message: String,
    },
}

impl PlansFile {
    /// Parse a plans file from a string.
    pub fn from_toml_str(text: &str) -> Result<Self, ConfigError> {
        Self::parse(text, "<string>")
    }

    /// Read and parse a plans file.
    pub fn load(path: impl AsRef<Path>) -> Result<Self, ConfigError> {
        let path = path.as_ref();
        let text = std::fs::read_to_string(path)
            .map_err(|source| ConfigError::Io { path: path.display().to_string(), source })?;
        Self::parse(&text, &path.display().to_string())
    }

    fn parse(text: &str, origin: &str) -> Result<Self, ConfigError> {
        toml::from_str(text).map_err(|e| ConfigError::Parse { origin: origin.to_owned(), message: e.to_string() })
    }
}

/// What to do when several paths change the same key and the join leaves it unresolved.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OnConflict {
    /// Drop the key from the merged map. Logged and counted.
    Drop,
    /// Fail the request with a merge-conflict error. Logged and counted.
    #[default]
    Error,
}

fn default_time_budget_ms() -> u64 {
    1000
}

fn default_choice_cases() -> usize {
    1024
}

/// One plan.
///
/// A plan with a `terminal` is *served*: a listener runs it for a request,
/// from its decode node to its encode node. A plan without one is *called*:
/// a `call` or `for_each` node runs it with its `inputs` already in the map,
/// and it hands its `outputs` back.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlanConfig {
    /// The node every run starts at: the decode node of a served plan, any
    /// node of a called plan.
    pub root: String,
    /// The node that answers when a served plan fails. A called plan has
    /// none: its failure fails the node that called it.
    #[serde(default)]
    pub terminal: Option<String>,
    /// A called plan's keys that are in the map before its first node runs,
    /// set by the caller.
    #[serde(default)]
    pub inputs: Vec<String>,
    /// A called plan's keys handed back to the caller when it ends. Each
    /// must be engraved on every path to the end.
    #[serde(default)]
    pub outputs: Vec<String>,
    /// Time budget per request, in milliseconds.
    #[serde(default = "default_time_budget_ms")]
    pub time_budget_ms: u64,
    /// Merge-conflict policy.
    #[serde(default)]
    pub on_conflict: OnConflict,
    /// When the data check can't show at once that a key a node requires
    /// (`read k: T`) is there, it tries each combination of the branch and
    /// multibranch choices before the node, up to this many. Past it, or at
    /// 0, the read is rejected.
    #[serde(default = "default_choice_cases")]
    pub choice_cases: usize,
    /// Edges, as `"from -> to"` or `"from -> to : label"`.
    #[serde(default)]
    pub links: Vec<String>,
    /// Nodes by name.
    pub nodes: BTreeMap<String, NodeConfig>,
}

impl PlanConfig {
    /// True for a called plan: one without a terminal.
    pub fn is_called(&self) -> bool {
        self.terminal.is_none()
    }

    /// The plans this plan's `call` and `for_each` nodes run, by node.
    pub fn calls(&self) -> impl Iterator<Item = (&str, &str)> {
        self.nodes.iter().filter_map(|(node, cfg)| cfg.called_plan().map(|plan| (node.as_str(), plan)))
    }
}

/// What a `for_each` node does when a run fails.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OnError {
    /// Fail the node, and cancel the runs still going.
    #[default]
    Fail,
    /// Leave the element out of the outputs and list it under `failed`.
    Collect,
}

/// One node of a plan: a module, or a `call` or `for_each` node that runs a
/// called plan. Exactly one of `module`, `call` and `for_each` is set.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeConfig {
    /// Registered module name.
    #[serde(default)]
    pub module: Option<String>,
    /// A called plan to run once, with values from this plan's map.
    #[serde(default)]
    pub call: Option<String>,
    /// A list key of this plan: run `plan` once per element.
    #[serde(default)]
    pub for_each: Option<String>,
    /// `for_each`: the called plan to run per element.
    #[serde(default)]
    pub plan: Option<String>,
    /// `for_each`: the called plan's input that receives each element.
    #[serde(default, rename = "as")]
    pub as_key: Option<String>,
    /// `call` and `for_each`: the called plan's inputs, each from a key of
    /// this plan (`called = "caller"`). A `for_each` passes the same value to
    /// every run.
    #[serde(default)]
    pub inputs: BTreeMap<String, String>,
    /// `call` and `for_each`: the called plan's outputs, each into a key of
    /// this plan (`called = "caller"`). A `for_each` collects every run's
    /// value into a list, in input order.
    #[serde(default)]
    pub outputs: BTreeMap<String, String>,
    /// `for_each`: how many runs may go at once (default 1).
    #[serde(default)]
    pub concurrency: Option<usize>,
    /// `for_each`: what a failed run does (default `fail`).
    #[serde(default)]
    pub on_error: Option<OnError>,
    /// `for_each` with `on_error = "collect"`: the key that lists the
    /// elements whose runs failed.
    #[serde(default)]
    pub failed: Option<String>,
    /// Module contract key renames, local name to plan key name.
    #[serde(default)]
    pub rename: BTreeMap<String, String>,
    /// The module's own config table.
    #[serde(default)]
    pub config: Option<toml::Value>,
    /// Run this fork's paths, or this `for_each` node's runs, on separate
    /// tasks (for CPU-heavy work).
    #[serde(default)]
    pub spawn: bool,
}

impl NodeConfig {
    /// A module node.
    pub fn module(name: impl Into<String>) -> Self {
        Self { module: Some(name.into()), ..Self::default() }
    }

    /// The called plan a `call` or `for_each` node runs.
    pub fn called_plan(&self) -> Option<&str> {
        self.call.as_deref().or(self.for_each.as_ref().and(self.plan.as_deref()))
    }

    /// What the node runs, for messages and drawings: the module's name,
    /// `call <plan>` or `for_each <plan>`.
    pub fn label(&self) -> String {
        match (&self.module, &self.call, &self.plan) {
            (Some(module), _, _) => module.clone(),
            (None, Some(plan), _) => format!("call {plan}"),
            (None, None, Some(plan)) => format!("for_each {plan}"),
            _ => String::from("?"),
        }
    }
}

/// A parsed link.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Link {
    /// Source node.
    pub from: String,
    /// Target node.
    pub to: String,
    /// Branch label, for links out of a branch node.
    pub label: Option<String>,
}

fn is_name(s: &str) -> bool {
    !s.is_empty() && s.chars().all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

/// Parse `"from -> to"` or `"from -> to : label"`.
pub fn parse_link(text: &str) -> Result<Link, String> {
    let (from, rest) = text
        .split_once("->")
        .ok_or_else(|| format!("link `{text}` is not of the form `from -> to` or `from -> to : label`"))?;
    let (to, label) = match rest.split_once(':') {
        Some((to, label)) => (to, Some(label.trim())),
        None => (rest, None),
    };
    let (from, to) = (from.trim(), to.trim());
    for part in [from, to].into_iter().chain(label) {
        if !is_name(part) {
            return Err(format!("link `{text}`: `{part}` is not a valid name (letters, digits, `_` and `-`)"));
        }
    }
    Ok(Link { from: from.to_owned(), to: to.to_owned(), label: label.map(str::to_owned) })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn links_parse() {
        assert_eq!(parse_link("a -> b").unwrap(), Link { from: "a".into(), to: "b".into(), label: None });
        assert_eq!(
            parse_link(" branch->stock : stock ").unwrap(),
            Link { from: "branch".into(), to: "stock".into(), label: Some("stock".into()) }
        );
        assert!(parse_link("a b").is_err());
        assert!(parse_link("a -> ").is_err());
        assert!(parse_link("a -> b : ").is_err());
        assert!(parse_link("a -> b c").is_err());
    }

    #[test]
    fn plans_file_parses_the_documented_example() {
        let text = r#"
            [plans.quote]
            root = "decode"
            terminal = "error"
            time_budget_ms = 80
            on_conflict = "drop"
            links = ["decode -> reply"]

            [plans.quote.nodes]
            decode = { module = "OrderDecoder" }
            eta    = { module = "Eta", rename = { days = "transit_days" } }
            price  = { module = "Pricing", config = { service = "prices" } }
            reply  = { module = "QuoteEncoder" }
            error  = { module = "ErrorEncoder" }
        "#;
        let file = PlansFile::from_toml_str(text).unwrap();
        let plan = &file.plans["quote"];
        assert_eq!(plan.time_budget_ms, 80);
        assert_eq!(plan.on_conflict, OnConflict::Drop);
        assert_eq!(plan.nodes["eta"].rename["days"], "transit_days");
        assert!(!plan.is_called());
        assert!(plan.nodes["price"].config.is_some());
    }

    #[test]
    fn called_plans_and_call_nodes_parse() {
        let text = r#"
            [plans.price_item]
            inputs  = ["item", "tier"]
            outputs = ["line"]
            root = "stock"
            [plans.price_item.nodes]
            stock = { module = "Stock" }

            [plans.cart]
            root = "decode"
            terminal = "error"
            [plans.cart.nodes]
            each = { for_each = "items", as = "item", plan = "price_item", inputs = { tier = "tier" },
                     outputs = { line = "lines" }, concurrency = 8, on_error = "collect", failed = "bad" }
            price = { call = "price_item", inputs = { item = "item", tier = "tier" }, outputs = { line = "line" } }
        "#;
        let file = PlansFile::from_toml_str(text).unwrap();
        let called = &file.plans["price_item"];
        assert!(called.is_called());
        assert_eq!(called.inputs, ["item", "tier"]);
        let cart = &file.plans["cart"];
        let each = &cart.nodes["each"];
        assert_eq!(each.as_key.as_deref(), Some("item"));
        assert_eq!(each.on_error, Some(OnError::Collect));
        assert_eq!(each.label(), "for_each price_item");
        assert_eq!(cart.nodes["price"].label(), "call price_item");
        let calls: Vec<_> = cart.calls().collect();
        assert_eq!(calls, [("each", "price_item"), ("price", "price_item")]);
    }

    #[test]
    fn unknown_fields_are_rejected() {
        let text = r#"
            [plans.p]
            root = "a"
            terminal = "e"
            colour = "blue"
            nodes = {}
        "#;
        let err = PlansFile::from_toml_str(text).unwrap_err().to_string();
        assert!(err.contains("colour"), "{err}");
    }
}
