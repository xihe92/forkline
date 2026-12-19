//! Graph rules that need no module information.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use petgraph::algo::is_cyclic_directed;
use petgraph::graph::DiGraph;

use crate::config::{PlanConfig, parse_link};
use crate::diagnostic::Diagnostic;

/// A plan's nodes and edges, indexed. Node indexes follow sorted node names.
#[derive(Clone, Debug)]
pub struct PlanGraph {
    /// Node names, sorted; a node's index is its position here.
    pub names: Vec<String>,
    /// Outgoing edges per node: target index and optional label, in link order.
    pub children: Vec<Vec<(usize, Option<String>)>>,
    /// Incoming edges per node: source indexes, in link order.
    pub parents: Vec<Vec<usize>>,
    /// Index of the root node.
    pub root: usize,
    /// Index of the terminal node; `None` for a called plan.
    pub terminal: Option<usize>,
}

impl PlanGraph {
    /// Index of a node by name.
    pub fn index_of(&self, name: &str) -> Option<usize> {
        self.names.binary_search_by(|n| n.as_str().cmp(name)).ok()
    }

    /// True when `node` is the terminal.
    pub fn is_terminal(&self, node: usize) -> bool {
        self.terminal == Some(node)
    }

    /// True when the node has two or more children and is not a branch.
    /// (Whether it is a branch depends on its module, so callers pass that in.)
    pub fn is_fork(&self, node: usize, is_branch: bool) -> bool {
        !is_branch && self.children.get(node).is_some_and(|c| c.len() >= 2)
    }
}

/// Check a plan's graph rules without any module information.
///
/// Returns the indexed graph when it is well-formed enough to analyse
/// further (every link names existing nodes, root and terminal exist), plus
/// every problem found.
pub fn check_structure(name: &str, plan: &PlanConfig) -> (Option<PlanGraph>, Vec<Diagnostic>) {
    let mut diags = Vec::new();
    if plan.time_budget_ms == 0 {
        diags.push(Diagnostic::plan(name, "time_budget_ms must be greater than 0"));
    }
    check_keys(name, plan, &mut diags);
    for (node, cfg) in &plan.nodes {
        check_node(name, node, cfg, &mut diags);
    }

    let names: Vec<String> = plan.nodes.keys().cloned().collect();
    let index: BTreeMap<&str, usize> = names.iter().enumerate().map(|(i, n)| (n.as_str(), i)).collect();

    let root = index.get(plan.root.as_str()).copied();
    if root.is_none() {
        diags.push(Diagnostic::plan(name, format!("root `{}` is not a node of this plan", plan.root)));
    }
    let mut terminal_ok = true;
    let terminal = match &plan.terminal {
        Some(t) => {
            let found = index.get(t.as_str()).copied();
            if found.is_none() {
                diags.push(Diagnostic::plan(name, format!("terminal `{t}` is not a node of this plan")));
                terminal_ok = false;
            }
            if plan.root == *t {
                diags.push(Diagnostic::plan(name, "root and terminal must be different nodes"));
            }
            found
        }
        None => None,
    };

    let mut children: Vec<Vec<(usize, Option<String>)>> = vec![Vec::new(); names.len()];
    let mut parents: Vec<Vec<usize>> = vec![Vec::new(); names.len()];
    let mut seen_edges = BTreeSet::new();
    let mut links_ok = true;
    for text in &plan.links {
        let link = match parse_link(text) {
            Ok(link) => link,
            Err(message) => {
                diags.push(Diagnostic::plan(name, message));
                links_ok = false;
                continue;
            }
        };
        let (Some(&from), Some(&to)) = (index.get(link.from.as_str()), index.get(link.to.as_str())) else {
            for end in [&link.from, &link.to] {
                if !index.contains_key(end.as_str()) {
                    diags.push(Diagnostic::plan(name, format!("link `{text}` names unknown node `{end}`")));
                }
            }
            links_ok = false;
            continue;
        };
        if from == to {
            diags.push(Diagnostic::node(name, &link.from, "links to itself"));
            links_ok = false;
            continue;
        }
        if !seen_edges.insert((from, to)) {
            diags.push(Diagnostic::plan(name, format!("link `{text}` is listed twice")));
            continue;
        }
        children[from].push((to, link.label));
        parents[to].push(from);
    }

    let Some(root) = root else {
        return (None, diags);
    };
    if !links_ok || !terminal_ok {
        return (None, diags);
    }

    // The terminal is reached only on failure, never through a link.
    if let Some(terminal) = terminal
        && (!children[terminal].is_empty() || !parents[terminal].is_empty())
    {
        diags.push(Diagnostic::node(name, &names[terminal], "the terminal node cannot have links"));
    }
    if !parents[root].is_empty() {
        diags.push(Diagnostic::node(name, &names[root], "the root node cannot have incoming links"));
    }

    // Labels: all or none on a node's outgoing links, and unique.
    for (i, edges) in children.iter().enumerate() {
        let labelled = edges.iter().filter(|(_, l)| l.is_some()).count();
        if labelled != 0 && labelled != edges.len() {
            diags.push(Diagnostic::node(
                name,
                &names[i],
                "either every outgoing link carries a branch label or none does",
            ));
        }
        let mut labels = BTreeSet::new();
        for label in edges.iter().filter_map(|(_, l)| l.as_deref()) {
            if !labels.insert(label) {
                diags.push(Diagnostic::node(name, &names[i], format!("branch label `{label}` is used twice")));
            }
        }
    }

    // No cycles.
    let mut g = DiGraph::<(), ()>::with_capacity(names.len(), plan.links.len());
    let ids: Vec<_> = (0..names.len()).map(|_| g.add_node(())).collect();
    for (from, edges) in children.iter().enumerate() {
        for (to, _) in edges {
            if let (Some(&a), Some(&b)) = (ids.get(from), ids.get(*to)) {
                g.add_edge(a, b, ());
            }
        }
    }
    if is_cyclic_directed(&g) {
        diags.push(Diagnostic::plan(name, "the links form a cycle"));
    }

    // Every node except the terminal is reachable from the root.
    let mut reached = vec![false; names.len()];
    let mut queue = VecDeque::from([root]);
    reached[root] = true;
    while let Some(n) = queue.pop_front() {
        for (c, _) in &children[n] {
            if !reached[*c] {
                reached[*c] = true;
                queue.push_back(*c);
            }
        }
    }
    for (i, r) in reached.iter().enumerate() {
        if !r && Some(i) != terminal {
            diags.push(Diagnostic::node(name, &names[i], "is not reachable from the root"));
        }
    }

    (Some(PlanGraph { names, children, parents, root, terminal }), diags)
}

/// A called plan's `inputs` and `outputs` are valid key names, each listed
/// once; a served plan has neither.
fn check_keys(name: &str, plan: &PlanConfig, diags: &mut Vec<Diagnostic>) {
    if !plan.is_called() {
        if !plan.inputs.is_empty() || !plan.outputs.is_empty() {
            diags.push(Diagnostic::plan(
                name,
                "a served plan (one with a terminal) has no `inputs` or `outputs`: its request body goes to its \
                 decode node; drop the terminal to make it a called plan",
            ));
        }
        return;
    }
    for (what, keys) in [("input", &plan.inputs), ("output", &plan.outputs)] {
        let mut seen = BTreeSet::new();
        for key in keys {
            if !is_key(key) {
                diags.push(Diagnostic::plan(name, format!("{what} `{key}` is not a valid key name")));
            } else if !seen.insert(key) {
                diags.push(Diagnostic::plan(name, format!("{what} `{key}` is listed twice")));
            }
        }
    }
}

fn is_key(s: &str) -> bool {
    !s.is_empty() && s.chars().all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

/// A node is exactly one of a module, a `call` or a `for_each`, with only
/// the settings that kind takes.
fn check_node(plan: &str, node: &str, cfg: &crate::config::NodeConfig, diags: &mut Vec<Diagnostic>) {
    let set = [cfg.module.is_some(), cfg.call.is_some(), cfg.for_each.is_some()].iter().filter(|&&b| b).count();
    if set != 1 {
        diags.push(Diagnostic::node(plan, node, "set exactly one of `module`, `call` and `for_each`"));
        return;
    }
    let mut not_for = |setting: &str, is_set: bool, kind: &str| {
        if is_set {
            diags.push(Diagnostic::node(plan, node, format!("`{setting}` does not apply to a {kind} node")));
        }
    };
    if cfg.module.is_some() {
        for (setting, is_set) in [
            ("inputs", !cfg.inputs.is_empty()),
            ("outputs", !cfg.outputs.is_empty()),
            ("plan", cfg.plan.is_some()),
            ("as", cfg.as_key.is_some()),
            ("concurrency", cfg.concurrency.is_some()),
            ("on_error", cfg.on_error.is_some()),
            ("failed", cfg.failed.is_some()),
        ] {
            not_for(setting, is_set, "module");
        }
        return;
    }
    let kind = if cfg.call.is_some() { "call" } else { "for_each" };
    not_for("rename", !cfg.rename.is_empty(), kind);
    not_for("config", cfg.config.is_some(), kind);
    if cfg.call.is_some() {
        for (setting, is_set) in [
            ("plan", cfg.plan.is_some()),
            ("as", cfg.as_key.is_some()),
            ("concurrency", cfg.concurrency.is_some()),
            ("on_error", cfg.on_error.is_some()),
            ("failed", cfg.failed.is_some()),
        ] {
            not_for(setting, is_set, "call");
        }
        return;
    }
    if cfg.plan.is_none() {
        diags.push(Diagnostic::node(plan, node, "a `for_each` node needs `plan`, the called plan to run per element"));
    }
    if cfg.as_key.is_none() {
        diags.push(Diagnostic::node(
            plan,
            node,
            "a `for_each` node needs `as`, the called plan's input that receives each element",
        ));
    }
    if cfg.concurrency == Some(0) {
        diags.push(Diagnostic::node(plan, node, "`concurrency` must be at least 1"));
    }
    let collect = cfg.on_error == Some(crate::config::OnError::Collect);
    match (collect, &cfg.failed) {
        (true, None) => diags.push(Diagnostic::node(
            plan,
            node,
            "`on_error = \"collect\"` needs `failed`, the key that lists the elements whose runs failed",
        )),
        (false, Some(_)) => {
            diags.push(Diagnostic::node(plan, node, "`failed` applies only with `on_error = \"collect\"`"));
        }
        _ => {}
    }
    if let Some(as_key) = &cfg.as_key
        && cfg.inputs.contains_key(as_key)
    {
        diags.push(Diagnostic::node(
            plan,
            node,
            format!("`{as_key}` is `as`, so each element goes there; it can't be in `inputs` too"),
        ));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::PlansFile;

    fn check(text: &str) -> Vec<String> {
        let file = PlansFile::from_toml_str(text).unwrap();
        let (name, plan) = file.plans.iter().next().unwrap();
        check_structure(name, plan).1.iter().map(ToString::to_string).collect()
    }

    const NODES: &str = r#"
        [plans.p.nodes]
        a = { module = "A" }
        b = { module = "B" }
        c = { module = "C" }
        e = { module = "E" }
    "#;

    fn plan(links: &str) -> String {
        format!("[plans.p]\nroot = \"a\"\nterminal = \"e\"\nlinks = [{links}]\n{NODES}")
    }

    #[test]
    fn served_plans_have_no_inputs_and_called_plans_list_keys_once() {
        let text = plan(r#""a -> b", "b -> c""#).replace("links =", "inputs = [\"x\"]\nlinks =");
        assert!(check(&text).iter().any(|m| m.contains("a served plan")), "{:?}", check(&text));
        let text = "[plans.p]\nroot = \"a\"\ninputs = [\"x\", \"x\"]\noutputs = [\"y z\"]\n\
                    [plans.p.nodes]\na = { module = \"A\" }\n";
        let d = check(text);
        assert!(d.iter().any(|m| m.contains("input `x` is listed twice")), "{d:?}");
        assert!(d.iter().any(|m| m.contains("output `y z` is not a valid key name")), "{d:?}");
    }

    #[test]
    fn a_node_is_one_kind_with_only_its_settings() {
        let text = "[plans.p]\nroot = \"a\"\n[plans.p.nodes]\n\
                    a = { module = \"A\", call = \"q\" }\n\
                    b = { module = \"B\", plan = \"q\" }\n\
                    c = { call = \"q\", rename = { x = \"y\" }, concurrency = 2 }\n\
                    d = { for_each = \"xs\", on_error = \"collect\" }\n\
                    e = { for_each = \"xs\", plan = \"q\", as = \"x\", inputs = { x = \"x\" }, failed = \"f\", concurrency = 0 }\n";
        let d = check(text);
        let has = |node: &str, text: &str| d.iter().any(|m| m.contains(&format!("node `{node}`")) && m.contains(text));
        assert!(has("a", "set exactly one of"), "{d:?}");
        assert!(has("b", "`plan` does not apply to a module node"), "{d:?}");
        assert!(has("c", "`rename` does not apply to a call node"), "{d:?}");
        assert!(has("c", "`concurrency` does not apply to a call node"), "{d:?}");
        assert!(has("d", "needs `plan`"), "{d:?}");
        assert!(has("d", "needs `as`"), "{d:?}");
        assert!(has("d", "needs `failed`"), "{d:?}");
        assert!(has("e", "can't be in `inputs` too"), "{d:?}");
        assert!(has("e", "`failed` applies only with"), "{d:?}");
        assert!(has("e", "`concurrency` must be at least 1"), "{d:?}");
    }

    #[test]
    fn root_and_terminal_differ_links_are_unique_and_the_budget_is_positive() {
        let text = plan(r#""a -> b", "b -> c""#).replace("terminal = \"e\"", "terminal = \"a\"");
        assert!(
            check(&text).iter().any(|m| m.contains("root and terminal must be different nodes")),
            "{:?}",
            check(&text)
        );

        let e = check(&plan(r#""a -> b", "a -> b", "b -> c""#));
        assert!(e.iter().any(|m| m.contains("link `a -> b` is listed twice")), "{e:?}");

        let text = plan(r#""a -> b", "b -> c""#).replace("links =", "time_budget_ms = 0\nlinks =");
        assert!(check(&text).iter().any(|m| m.contains("time_budget_ms must be greater than 0")), "{:?}", check(&text));
    }

    #[test]
    fn a_chain_is_clean() {
        assert_eq!(check(&plan(r#""a -> b", "b -> c""#)), Vec::<String>::new());
    }

    #[test]
    fn cycles_are_rejected() {
        let d = check(&plan(r#""a -> b", "b -> c", "c -> b""#));
        assert!(d.iter().any(|m| m.contains("cycle")), "{d:?}");
    }

    #[test]
    fn unreachable_nodes_are_rejected() {
        let d = check(&plan(r#""a -> b""#));
        assert_eq!(d, vec!["plan `p`, node `c`: is not reachable from the root"]);
    }

    #[test]
    fn terminal_and_root_links_are_rejected() {
        let d = check(&plan(r#""a -> b", "b -> c", "c -> e", "b -> a""#));
        assert!(d.iter().any(|m| m.contains("terminal node cannot have links")), "{d:?}");
        assert!(d.iter().any(|m| m.contains("root node cannot have incoming")), "{d:?}");
    }

    #[test]
    fn labels_must_be_all_or_none_and_unique() {
        let d = check(&plan(r#""a -> b : x", "a -> c""#));
        assert!(d.iter().any(|m| m.contains("every outgoing link")), "{d:?}");
        let d = check(&plan(r#""a -> b : x", "a -> c : x""#));
        assert!(d.iter().any(|m| m.contains("used twice")), "{d:?}");
    }

    #[test]
    fn unknown_nodes_and_bad_links_are_reported_together() {
        let d = check(&plan(r#""a -> zz", "a b", "a -> a""#));
        assert_eq!(d.len(), 3, "{d:?}");
    }

    #[test]
    fn missing_root_and_terminal() {
        let text = "[plans.p]\nroot = \"x\"\nterminal = \"y\"\n[plans.p.nodes]\na = { module = \"A\" }\n";
        let d = check(text);
        assert_eq!(d.len(), 2, "{d:?}");
    }
}
