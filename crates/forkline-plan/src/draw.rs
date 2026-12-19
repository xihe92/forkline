//! Drawing a plan: a layered layout, written as SVG, Graphviz DOT or Mermaid.
//!
//! The layout is the standard one for a DAG, done once per plan:
//!
//! 1. each node goes in a column by its longest path from the root, so every
//!    link points right;
//! 2. a link that skips columns gets a hidden waypoint in each column it
//!    crosses, so it bends around the boxes there;
//! 3. each column is reordered a fixed number of times to cut crossings (by
//!    the average position of each node's neighbours), keeping the best
//!    order found;
//! 4. boxes are placed and links drawn as curves through their waypoints.
//!
//! The same plan always gives the same drawing. The work is bounded: a fixed
//! number of sweeps, each linear in the links between two columns, plus a
//! crossing count that is quadratic in the links between two columns.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use crate::config::PlanConfig;
use crate::describe::PlanDescription;
use crate::graph::check_structure;

/// What a box stands for; it decides the box's shape.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GraphKind {
    /// The decode node.
    Decode,
    /// A module.
    Module,
    /// A branch: one arm runs.
    Branch,
    /// A multibranch: any set of arms runs.
    MultiBranch,
    /// A node with labelled links, from plan files alone (branch or multibranch).
    Choice,
    /// A join.
    Join,
    /// The encode node.
    Encode,
    /// The terminal node.
    Terminal,
}

impl GraphKind {
    fn class(self) -> &'static str {
        match self {
            GraphKind::Decode => "decode",
            GraphKind::Module => "module",
            GraphKind::Branch => "branch",
            GraphKind::MultiBranch => "multibranch",
            GraphKind::Choice => "choice",
            GraphKind::Join => "join",
            GraphKind::Encode => "encode",
            GraphKind::Terminal => "terminal",
        }
    }

    fn is_decision(self) -> bool {
        matches!(self, GraphKind::Branch | GraphKind::MultiBranch | GraphKind::Choice)
    }
}

/// One box.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GraphNode {
    /// Node name, the box's first line.
    pub name: String,
    /// The box's second line: the module, and its kind when known.
    pub subtitle: String,
    /// The box's shape.
    pub kind: GraphKind,
    /// The node's paths run on their own tasks.
    pub spawn: bool,
}

/// One link.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GraphEdge {
    /// Source box.
    pub from: usize,
    /// Target box.
    pub to: usize,
    /// The label a branch chooses it by.
    pub label: Option<String>,
    /// The link leads to a path that can't reach the reply: drawn dashed.
    pub detached: bool,
}

/// A plan ready to draw.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GraphView {
    /// Plan name.
    pub title: String,
    /// Boxes.
    pub nodes: Vec<GraphNode>,
    /// Links.
    pub edges: Vec<GraphEdge>,
    /// The root box.
    pub root: usize,
    /// The terminal box, drawn apart: it can run after any node.
    pub terminal: Option<usize>,
}

impl GraphView {
    /// The view of a described plan: kinds, modules and detached paths known.
    pub fn from_description(plan: &PlanDescription) -> Self {
        let index: BTreeMap<&str, usize> = plan.nodes.iter().enumerate().map(|(i, n)| (n.name.as_str(), i)).collect();
        let nodes = plan
            .nodes
            .iter()
            .map(|n| GraphNode {
                name: n.name.clone(),
                subtitle: n.module.clone(),
                kind: match n.kind {
                    "decode" => GraphKind::Decode,
                    "branch" => GraphKind::Branch,
                    "multibranch" => GraphKind::MultiBranch,
                    "join" => GraphKind::Join,
                    "encode" => GraphKind::Encode,
                    "terminal" => GraphKind::Terminal,
                    _ => GraphKind::Module,
                },
                spawn: n.spawn,
            })
            .collect();
        let edges = plan
            .edges
            .iter()
            .filter_map(|e| {
                Some(GraphEdge {
                    from: *index.get(e.from.as_str())?,
                    to: *index.get(e.to.as_str())?,
                    label: e.label.clone(),
                    detached: false,
                })
            })
            .collect();
        let mut view = Self {
            title: plan.name.clone(),
            nodes,
            edges,
            root: index.get(plan.root.as_str()).copied().unwrap_or(0),
            terminal: plan.terminal.as_deref().and_then(|t| index.get(t).copied()),
        };
        view.mark_detached();
        view
    }

    /// The view of a plan from its file alone, with no modules: kinds are
    /// guessed from the graph (labelled links mean a choice, two incoming
    /// links a join), and detached paths aren't marked. Fails with the graph
    /// rules' problems when the plan can't be drawn.
    pub fn from_config(name: &str, plan: &PlanConfig) -> Result<Self, Vec<String>> {
        let (graph, problems) = check_structure(name, plan);
        let Some(graph) = graph else {
            return Err(problems.iter().map(ToString::to_string).collect());
        };
        if !problems.is_empty() {
            return Err(problems.iter().map(ToString::to_string).collect());
        }
        let nodes = graph
            .names
            .iter()
            .enumerate()
            .map(|(i, node)| {
                let module = plan.nodes.get(node).map_or_else(String::new, |n| n.label());
                let kind = if i == graph.root && !plan.is_called() {
                    GraphKind::Decode
                } else if graph.is_terminal(i) {
                    GraphKind::Terminal
                } else if graph.children[i].iter().any(|(_, l)| l.is_some()) {
                    GraphKind::Choice
                } else if graph.parents[i].len() >= 2 {
                    GraphKind::Join
                } else {
                    GraphKind::Module
                };
                let spawn = plan.nodes.get(node).is_some_and(|n| n.spawn);
                GraphNode { name: node.clone(), subtitle: module, kind, spawn }
            })
            .collect();
        let edges = graph
            .children
            .iter()
            .enumerate()
            .flat_map(|(from, children)| {
                children.iter().map(move |(to, label)| GraphEdge {
                    from,
                    to: *to,
                    label: label.clone(),
                    detached: false,
                })
            })
            .collect();
        Ok(Self { title: name.to_owned(), nodes, edges, root: graph.root, terminal: graph.terminal })
    }

    /// Mark links into paths that can't reach the encode node.
    fn mark_detached(&mut self) {
        let Some(encode) = self.nodes.iter().position(|n| n.kind == GraphKind::Encode) else {
            return;
        };
        let mut reaches = vec![false; self.nodes.len()];
        reaches[encode] = true;
        // Links only point forward, so repeating until nothing changes ends
        // after at most one pass per column.
        let mut changed = true;
        while changed {
            changed = false;
            for e in &self.edges {
                if reaches[e.to] && !reaches[e.from] {
                    reaches[e.from] = true;
                    changed = true;
                }
            }
        }
        for e in &mut self.edges {
            e.detached = !reaches[e.to];
        }
    }
}

/// Where a box sits, top-left corner and size.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Placed {
    /// Left edge.
    pub x: f64,
    /// Top edge.
    pub y: f64,
    /// Width.
    pub w: f64,
    /// Height.
    pub h: f64,
}

/// A link's route: the points its curve passes through, start to end.
#[derive(Clone, Debug, PartialEq)]
pub struct Routed {
    /// Points from the source's right edge to the target's left edge.
    pub points: Vec<(f64, f64)>,
}

/// A laid-out plan.
#[derive(Clone, Debug, PartialEq)]
pub struct Layout {
    /// Drawing width.
    pub width: f64,
    /// Drawing height.
    pub height: f64,
    /// One per box, in the view's order.
    pub nodes: Vec<Placed>,
    /// One per link, in the view's order.
    pub edges: Vec<Routed>,
    /// Link crossings left after reordering.
    pub crossings: usize,
}

const BOX_H: f64 = 44.0;
const CHAR_W: f64 = 7.8;
const PAD_X: f64 = 14.0;
const MIN_BOX_W: f64 = 96.0;
const GAP_X: f64 = 72.0;
/// Room under each box for one line of text (the graph page's live numbers).
const GAP_Y: f64 = 30.0;
const WAYPOINT_H: f64 = 12.0;
const MARGIN: f64 = 24.0;
const SWEEPS: usize = 12;

fn box_width(node: &GraphNode) -> f64 {
    let chars = node.name.chars().count().max(node.subtitle.chars().count() + 2);
    (chars as f64).mul_add(CHAR_W, 2.0 * PAD_X).max(MIN_BOX_W)
}

/// An item in a column: a box, or a waypoint of a link that skips columns.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Item {
    Node(usize),
    Waypoint { edge: usize, step: usize },
}

/// Lay out `view`.
pub fn layout(view: &GraphView) -> Layout {
    let n = view.nodes.len();
    let is_main = |i: usize| Some(i) != view.terminal;

    // 1. Columns: the longest path from the root, in topological order.
    let mut column = vec![0usize; n];
    let mut indegree = vec![0usize; n];
    for e in &view.edges {
        indegree[e.to] += 1;
    }
    let mut ready: Vec<usize> = (0..n).filter(|&i| indegree[i] == 0).collect();
    ready.sort_unstable();
    let mut order = Vec::with_capacity(n);
    while let Some(i) = ready.pop() {
        order.push(i);
        for e in view.edges.iter().filter(|e| e.from == i) {
            column[e.to] = column[e.to].max(column[i] + 1);
            indegree[e.to] -= 1;
            if indegree[e.to] == 0 {
                ready.push(e.to);
            }
        }
    }
    let columns = (0..n).filter(|&i| is_main(i)).map(|i| column[i]).max().map_or(0, |c| c + 1);

    // 2. Waypoints for links that skip columns; each column's first order is
    // the order boxes are met walking the links from the root.
    let mut items: Vec<Vec<Item>> = vec![Vec::new(); columns];
    let mut seen = vec![false; n];
    let mut stack = vec![view.root];
    while let Some(i) = stack.pop() {
        if std::mem::replace(&mut seen[i], true) || !is_main(i) {
            continue;
        }
        items[column[i]].push(Item::Node(i));
        let children: Vec<usize> = view.edges.iter().filter(|e| e.from == i).map(|e| e.to).collect();
        stack.extend(children.into_iter().rev());
    }
    for i in 0..n {
        if !seen[i] && is_main(i) {
            items[column[i]].push(Item::Node(i));
        }
    }
    for (edge, e) in view.edges.iter().enumerate() {
        if !is_main(e.from) || !is_main(e.to) {
            continue;
        }
        for (step, items) in items.iter_mut().enumerate().take(column[e.to]).skip(column[e.from] + 1) {
            items.push(Item::Waypoint { edge, step });
        }
    }

    // Each item's neighbours in the columns either side.
    let chain = |e: usize, c: usize| -> Item {
        let edge = &view.edges[e];
        if c == column[edge.from] {
            Item::Node(edge.from)
        } else if c == column[edge.to] {
            Item::Node(edge.to)
        } else {
            Item::Waypoint { edge: e, step: c }
        }
    };
    let links_between = |c: usize| -> Vec<(Item, Item)> {
        let mut links = Vec::new();
        for (e, edge) in view.edges.iter().enumerate() {
            if !is_main(edge.from) || !is_main(edge.to) {
                continue;
            }
            if column[edge.from] <= c && column[edge.to] > c {
                links.push((chain(e, c), chain(e, c + 1)));
            }
        }
        links
    };
    let between: Vec<Vec<(Item, Item)>> = (0..columns.saturating_sub(1)).map(links_between).collect();

    // 3. Reorder by the neighbours' average position; keep the best order.
    let crossings_of = |items: &[Vec<Item>]| -> usize {
        let mut total = 0;
        for (c, links) in between.iter().enumerate() {
            let pos = |col: usize, item: Item| items[col].iter().position(|x| *x == item).unwrap_or(0);
            let ends: Vec<(usize, usize)> = links.iter().map(|(a, b)| (pos(c, *a), pos(c + 1, *b))).collect();
            for (i, a) in ends.iter().enumerate() {
                for b in &ends[i + 1..] {
                    if (a.0 < b.0 && a.1 > b.1) || (a.0 > b.0 && a.1 < b.1) {
                        total += 1;
                    }
                }
            }
        }
        total
    };
    let mut best = items.clone();
    let mut best_crossings = crossings_of(&best);
    for sweep in 0..SWEEPS {
        if best_crossings == 0 {
            break;
        }
        let downward = sweep % 2 == 0;
        let cols: Vec<usize> =
            if downward { (1..columns).collect() } else { (0..columns.saturating_sub(1)).rev().collect() };
        for c in cols {
            let (other, links) = if downward { (c - 1, &between[c - 1]) } else { (c + 1, &between[c]) };
            let pos_in = |col: usize, item: Item| items[col].iter().position(|x| *x == item);
            let mut keyed: Vec<(f64, usize, Item)> = items[c]
                .iter()
                .enumerate()
                .map(|(here, &item)| {
                    let mut sum = 0.0;
                    let mut count = 0.0;
                    for (a, b) in links {
                        let (mine, theirs) = if downward { (*b, *a) } else { (*a, *b) };
                        if mine == item
                            && let Some(p) = pos_in(other, theirs)
                        {
                            sum += p as f64;
                            count += 1.0;
                        }
                    }
                    // An item with no neighbours there keeps its place.
                    let key = if count > 0.0 { sum / count } else { here as f64 };
                    (key, here, item)
                })
                .collect();
            keyed.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
            items[c] = keyed.into_iter().map(|(_, _, item)| item).collect();
        }
        let crossings = crossings_of(&items);
        if crossings < best_crossings {
            best_crossings = crossings;
            best = items.clone();
        }
    }
    let items = best;

    // 4. Coordinates: columns left to right, each column centred vertically.
    let widths: Vec<f64> = view.nodes.iter().map(box_width).collect();
    let col_w: Vec<f64> = (0..columns)
        .map(|c| {
            items[c]
                .iter()
                .filter_map(|it| match it {
                    Item::Node(i) => Some(widths[*i]),
                    Item::Waypoint { .. } => None,
                })
                .fold(0.0, f64::max)
                .max(MIN_BOX_W)
        })
        .collect();
    let mut col_x = vec![MARGIN; columns];
    for c in 1..columns {
        col_x[c] = col_x[c - 1] + col_w[c - 1] + GAP_X;
    }
    let item_h = |it: &Item| if matches!(it, Item::Node(_)) { BOX_H } else { WAYPOINT_H };
    let col_h: Vec<f64> = items
        .iter()
        .map(|col| col.iter().map(item_h).sum::<f64>() + GAP_Y * col.len().saturating_sub(1) as f64)
        .collect();
    let tallest = col_h.iter().copied().fold(0.0, f64::max);
    let mut nodes = vec![Placed { x: 0.0, y: 0.0, w: 0.0, h: BOX_H }; n];
    // A waypoint crosses its column straight, edge to edge, so the link only
    // bends in the gaps between columns, never across a box.
    let mut waypoints: BTreeMap<(usize, usize), (f64, f64, f64)> = BTreeMap::new();
    for (c, col) in items.iter().enumerate() {
        let mut y = MARGIN + (tallest - col_h[c]) / 2.0;
        for it in col {
            match *it {
                Item::Node(i) => {
                    let x = col_x[c] + (col_w[c] - widths[i]) / 2.0;
                    nodes[i] = Placed { x, y, w: widths[i], h: BOX_H };
                }
                Item::Waypoint { edge, step } => {
                    waypoints.insert((edge, step), (col_x[c], col_x[c] + col_w[c], y + WAYPOINT_H / 2.0));
                }
            }
            y += item_h(it) + GAP_Y;
        }
    }
    let main_w = col_x.last().copied().unwrap_or(MARGIN) + col_w.last().copied().unwrap_or(0.0) + MARGIN;
    let mut height = tallest + 2.0 * MARGIN;
    let mut width = main_w;
    if let Some(t) = view.terminal {
        // The terminal sits apart, under a caption, below the main drawing.
        let y = height + 18.0;
        nodes[t] = Placed { x: MARGIN, y, w: widths[t], h: BOX_H };
        height = y + BOX_H + MARGIN;
        width = width.max(MARGIN + widths[t] + MARGIN);
    }

    let edges = view
        .edges
        .iter()
        .enumerate()
        .map(|(e, edge)| {
            let (a, b) = (nodes[edge.from], nodes[edge.to]);
            let mut points = vec![(a.x + a.w, a.y + a.h / 2.0)];
            for step in column[edge.from] + 1..column[edge.to] {
                if let Some(&(left, right, y)) = waypoints.get(&(e, step)) {
                    points.push((left, y));
                    points.push((right, y));
                }
            }
            points.push((b.x, b.y + b.h / 2.0));
            Routed { points }
        })
        .collect();
    Layout { width, height, nodes, edges, crossings: best_crossings }
}

fn escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            _ => out.push(c),
        }
    }
    out
}

fn path_through(points: &[(f64, f64)]) -> String {
    let mut d = String::new();
    let Some(&(x0, y0)) = points.first() else { return d };
    let _ = write!(d, "M{x0:.1},{y0:.1}");
    for pair in points.windows(2) {
        let ((x1, y1), (x2, y2)) = (pair[0], pair[1]);
        if (y1 - y2).abs() < f64::EPSILON {
            // Straight across a column, or between boxes level with each other.
            let _ = write!(d, " L{x2:.1},{y2:.1}");
        } else {
            let mid = f64::midpoint(x1, x2);
            let _ = write!(d, " C{mid:.1},{y1:.1} {mid:.1},{y2:.1} {x2:.1},{y2:.1}");
        }
    }
    d
}

const STYLE: &str = "\
svg.forkline-plan{--page:#ffffff;--fg:#1f2328;--muted:#59636e;--line:#8c959f;--box:#ffffff;--edge:#d0d7de;\
--decision:#fff8c5;--join:#ddf4ff;--end:#dafbe1;--fail:#ffebe9;--badge:#8250df;\
font:13px ui-monospace,SFMono-Regular,Menlo,Consolas,monospace}\
@media (prefers-color-scheme:dark){svg.forkline-plan{--page:#0d1117;--fg:#e6edf3;--muted:#9198a1;--line:#6e7681;\
--box:#161b22;--edge:#30363d;--decision:#3a3000;--join:#0c2d4a;--end:#0f3320;--fail:#3d1a1a;--badge:#a371f7}}\
.forkline-plan .bg{fill:var(--page)}\
.forkline-plan .node rect,.forkline-plan .node polygon{fill:var(--box);stroke:var(--edge);stroke-width:1.5}\
.forkline-plan .node.branch polygon,.forkline-plan .node.multibranch polygon,.forkline-plan .node.choice polygon{fill:var(--decision)}\
.forkline-plan .node.join rect{fill:var(--join)}\
.forkline-plan .node.decode rect,.forkline-plan .node.encode rect{fill:var(--end)}\
.forkline-plan .node.terminal rect{fill:var(--fail);stroke-dasharray:4 3}\
.forkline-plan .name{fill:var(--fg);font-weight:600}\
.forkline-plan .sub,.forkline-plan .caption,.forkline-plan .label{fill:var(--muted);font-size:11px}\
.forkline-plan .label{paint-order:stroke;stroke:var(--page);stroke-width:4px;stroke-linejoin:round}\
.forkline-plan .link{fill:none;stroke:var(--line);stroke-width:1.5}\
.forkline-plan .link.detached{stroke-dasharray:5 4}\
.forkline-plan .arrow{fill:var(--line)}\
.forkline-plan .badge{fill:var(--badge)}\
.forkline-plan .badge-text{fill:#fff;font-size:10px}";

/// The drawing as a self-contained SVG document. Every name is escaped. Boxes
/// carry `data-node` with the node's name, and links `data-from` and
/// `data-to`, so a page can attach behaviour to them.
pub fn to_svg(view: &GraphView, layout: &Layout) -> String {
    let mut s = String::new();
    let (w, h) = (layout.width.ceil(), layout.height.ceil());
    let _ = write!(
        s,
        "<svg xmlns=\"http://www.w3.org/2000/svg\" class=\"forkline-plan\" width=\"{w}\" height=\"{h}\" \
         viewBox=\"0 0 {w} {h}\" role=\"img\" aria-label=\"Plan {}\">",
        escape(&view.title)
    );
    let _ = write!(
        s,
        "<style>{STYLE}</style><defs><marker id=\"arrow\" viewBox=\"0 0 10 10\" refX=\"9\" refY=\"5\" \
         markerWidth=\"10\" markerHeight=\"10\" markerUnits=\"userSpaceOnUse\" orient=\"auto-start-reverse\"><path class=\"arrow\" \
         d=\"M0,0 L10,5 L0,10 z\"/></marker></defs>"
    );
    let _ = write!(s, "<rect class=\"bg\" width=\"{w}\" height=\"{h}\"/>");
    for (edge, route) in view.edges.iter().zip(&layout.edges) {
        let class = if edge.detached { "link detached" } else { "link" };
        let _ = write!(
            s,
            "<path class=\"{class}\" data-from=\"{}\" data-to=\"{}\" d=\"{}\" marker-end=\"url(#arrow)\"/>",
            escape(&view.nodes[edge.from].name),
            escape(&view.nodes[edge.to].name),
            path_through(&route.points)
        );
        // A label sits at the middle of its link's first curve, where links
        // from the same branch have already parted.
        if let (Some(label), [(x1, y1), (x2, y2), ..]) = (&edge.label, route.points.as_slice()) {
            let (x, y) = (f64::midpoint(*x1, *x2), f64::midpoint(*y1, *y2));
            let _ = write!(
                s,
                "<text class=\"label\" x=\"{x:.1}\" y=\"{:.1}\" text-anchor=\"middle\">{}</text>",
                y - 5.0,
                escape(label)
            );
        }
    }
    if let Some(t) = view.terminal {
        let p = layout.nodes[t];
        let _ = write!(s, "<text class=\"caption\" x=\"{:.1}\" y=\"{:.1}\">on any failure</text>", p.x, p.y - 6.0);
    }
    for (node, p) in view.nodes.iter().zip(&layout.nodes) {
        let _ = write!(s, "<g class=\"node {}\" data-node=\"{}\">", node.kind.class(), escape(&node.name));
        if node.kind.is_decision() {
            let (x, y, r, b, m) = (p.x, p.y, p.x + p.w, p.y + p.h, p.y + p.h / 2.0);
            let _ = write!(
                s,
                "<polygon points=\"{:.1},{y:.1} {:.1},{y:.1} {r:.1},{m:.1} {:.1},{b:.1} {:.1},{b:.1} {x:.1},{m:.1}\"/>",
                x + 10.0,
                r - 10.0,
                r - 10.0,
                x + 10.0
            );
        } else {
            let _ = write!(
                s,
                "<rect x=\"{:.1}\" y=\"{:.1}\" width=\"{:.1}\" height=\"{:.1}\" rx=\"6\"/>",
                p.x, p.y, p.w, p.h
            );
        }
        let cx = p.x + p.w / 2.0;
        let _ = write!(
            s,
            "<text class=\"name\" x=\"{cx:.1}\" y=\"{:.1}\" text-anchor=\"middle\">{}</text>",
            p.y + 19.0,
            escape(&node.name)
        );
        let _ = write!(
            s,
            "<text class=\"sub\" x=\"{cx:.1}\" y=\"{:.1}\" text-anchor=\"middle\">{}</text>",
            p.y + 35.0,
            escape(&node.subtitle)
        );
        if node.spawn {
            let bx = p.x + p.w - 40.0;
            let _ = write!(
                s,
                "<rect class=\"badge\" x=\"{bx:.1}\" y=\"{:.1}\" width=\"44\" height=\"14\" rx=\"7\"/>\
                 <text class=\"badge-text\" x=\"{:.1}\" y=\"{:.1}\" text-anchor=\"middle\">spawn</text>",
                p.y - 7.0,
                bx + 22.0,
                p.y + 3.5
            );
        }
        s.push_str("</g>");
    }
    s.push_str("</svg>\n");
    s
}

fn quoted_dot(text: &str) -> String {
    format!("\"{}\"", text.replace('\\', "\\\\").replace('"', "\\\""))
}

/// The plan as Graphviz DOT.
pub fn to_dot(view: &GraphView) -> String {
    let mut s = format!(
        "digraph {} {{\n  rankdir=LR;\n  node [shape=box, style=rounded, fontname=\"monospace\"];\n",
        quoted_dot(&view.title)
    );
    for node in &view.nodes {
        let shape = match node.kind {
            GraphKind::Branch | GraphKind::MultiBranch | GraphKind::Choice => "hexagon",
            GraphKind::Terminal => "box, style=dashed",
            _ => "box",
        };
        let label = format!("{}\n{}", node.name, node.subtitle);
        let _ = writeln!(s, "  {} [label={}, shape={shape}];", quoted_dot(&node.name), quoted_dot(&label));
    }
    for e in &view.edges {
        let mut attrs = Vec::new();
        if let Some(l) = &e.label {
            attrs.push(format!("label={}", quoted_dot(l)));
        }
        if e.detached {
            attrs.push("style=dashed".to_owned());
        }
        let attrs = if attrs.is_empty() { String::new() } else { format!(" [{}]", attrs.join(", ")) };
        let _ =
            writeln!(s, "  {} -> {}{attrs};", quoted_dot(&view.nodes[e.from].name), quoted_dot(&view.nodes[e.to].name));
    }
    s.push_str("}\n");
    s
}

fn mermaid_text(text: &str) -> String {
    text.replace('"', "#quot;").replace('<', "#lt;").replace('>', "#gt;")
}

/// The plan as a Mermaid flowchart, which GitHub and most wikis render.
pub fn to_mermaid(view: &GraphView) -> String {
    let mut s = String::from("flowchart LR\n");
    for (i, node) in view.nodes.iter().enumerate() {
        let label = format!("{}<br/><small>{}</small>", mermaid_text(&node.name), mermaid_text(&node.subtitle));
        let shape = match node.kind {
            GraphKind::Branch | GraphKind::MultiBranch | GraphKind::Choice => format!("{{{{\"{label}\"}}}}"),
            GraphKind::Decode | GraphKind::Encode => format!("([\"{label}\"])"),
            _ => format!("[\"{label}\"]"),
        };
        let _ = writeln!(s, "  n{i}{shape}");
    }
    for e in &view.edges {
        let arrow = if e.detached { "-.->" } else { "-->" };
        match &e.label {
            Some(l) => {
                let _ = writeln!(s, "  n{} {arrow}|\"{}\"| n{}", e.from, mermaid_text(l), e.to);
            }
            None => {
                let _ = writeln!(s, "  n{} {arrow} n{}", e.from, e.to);
            }
        }
    }
    s
}
