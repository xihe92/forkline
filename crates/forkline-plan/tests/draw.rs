//! Drawing plans: stored drawings, and properties of the layout.
//!
//! Set `FORKLINE_UPDATE_GOLDEN=1` to rewrite the stored drawings after an
//! intended change, then review the diff.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]

use std::path::PathBuf;

use forkline_plan::{GraphEdge, GraphKind, GraphNode, GraphView, PlansFile, layout, to_dot, to_mermaid, to_svg};

const QUOTE: &str = r#"
    [plans.quote]
    root = "decode"
    terminal = "error"
    time_budget_ms = 100
    links = [
      "decode -> route",
      "route -> standard : standard",
      "route -> express : express",
      "standard -> merge", "express -> merge",
      "merge -> encode",
      "decode -> audit",
    ]
    [plans.quote.nodes]
    decode   = { module = "OrderDecoder" }
    route    = { module = "ByFlag" }
    standard = { module = "Delivery" }
    express  = { module = "Delivery", spawn = false }
    merge    = { module = "Rejoin" }
    encode   = { module = "QuoteEncoder" }
    audit    = { module = "Audit" }
    error    = { module = "JsonError" }
"#;

fn quote() -> GraphView {
    let file = PlansFile::from_toml_str(QUOTE).unwrap();
    GraphView::from_config("quote", &file.plans["quote"]).unwrap()
}

fn golden(name: &str, actual: &str) {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/golden").join(name);
    if std::env::var_os("FORKLINE_UPDATE_GOLDEN").is_some() {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, actual).unwrap();
        return;
    }
    let expected = std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("{}: {e}; run with FORKLINE_UPDATE_GOLDEN=1 to create it", path.display()));
    assert!(expected == actual, "{} differs; run with FORKLINE_UPDATE_GOLDEN=1 and review the diff", path.display());
}

#[test]
fn a_plan_draws_the_same_every_time() {
    let view = quote();
    let svg = to_svg(&view, &layout(&view));
    assert_eq!(svg, to_svg(&quote(), &layout(&quote())));
    golden("quote.svg", &svg);
    golden("quote.dot", &to_dot(&view));
    golden("quote.mmd", &to_mermaid(&view));
}

#[test]
fn plan_files_give_kinds_guessed_from_the_graph() {
    let view = quote();
    let kind = |name: &str| view.nodes.iter().find(|n| n.name == name).unwrap().kind;
    assert_eq!(kind("decode"), GraphKind::Decode);
    assert_eq!(kind("route"), GraphKind::Choice);
    assert_eq!(kind("merge"), GraphKind::Join);
    assert_eq!(kind("error"), GraphKind::Terminal);
    assert_eq!(kind("standard"), GraphKind::Module);
    // A plan file that breaks the graph rules can't be drawn.
    let broken =
        PlansFile::from_toml_str(&QUOTE.replace("\"merge -> encode\",", "\"merge -> encode\", \"encode -> decode\","))
            .unwrap();
    assert!(GraphView::from_config("quote", &broken.plans["quote"]).is_err());
}

#[test]
fn names_are_escaped() {
    let mut view = quote();
    view.nodes[0].name = "<script>alert(\"x\")</script>".into();
    view.edges[0].label = Some("a&b".into());
    let svg = to_svg(&view, &layout(&view));
    assert!(!svg.contains("<script>"), "{svg}");
    assert!(svg.contains("&lt;script&gt;alert(&quot;x&quot;)&lt;/script&gt;"));
    assert!(!to_mermaid(&view).contains("<script>"));
    assert!(to_dot(&view).contains(r#"\"x\""#));
}

/// A generated plan: `width` parallel chains between forks and joins,
/// `layers` deep, with some links that skip layers, from a fixed seed.
fn generated(nodes: usize, seed: u64) -> GraphView {
    let mut state = seed;
    let mut next = move |n: usize| {
        state = state.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
        ((state >> 33) as usize) % n.max(1)
    };
    let node = |i: usize, kind: GraphKind| GraphNode {
        name: format!("node_{i}"),
        subtitle: format!("Module{}", i % 7),
        kind,
        spawn: i.is_multiple_of(11),
    };
    let mut view = GraphView {
        title: "generated".into(),
        nodes: vec![node(0, GraphKind::Decode)],
        edges: Vec::new(),
        root: 0,
        terminal: None,
    };
    // Each new node links from one to three earlier ones, keeping it a DAG.
    for i in 1..nodes {
        view.nodes.push(node(i, if i == nodes - 1 { GraphKind::Encode } else { GraphKind::Module }));
        let parents = 1 + next(3);
        let mut from: Vec<usize> = (0..parents).map(|_| i.saturating_sub(1 + next(6))).collect();
        from.sort_unstable();
        from.dedup();
        for f in from {
            view.edges.push(GraphEdge { from: f, to: i, label: None, detached: false });
        }
    }
    view
}

fn check_layout(view: &GraphView) {
    let l = layout(view);
    assert_eq!((l.nodes.len(), l.edges.len()), (view.nodes.len(), view.edges.len()));
    for (i, a) in l.nodes.iter().enumerate() {
        assert!(a.x >= 0.0 && a.y >= 0.0 && a.x + a.w <= l.width && a.y + a.h <= l.height, "node {i} is outside");
        for (j, b) in l.nodes.iter().enumerate().skip(i + 1) {
            let apart = a.x + a.w <= b.x || b.x + b.w <= a.x || a.y + a.h <= b.y || b.y + b.h <= a.y;
            assert!(apart, "nodes {i} and {j} overlap: {a:?} {b:?}");
        }
    }
    for (e, route) in view.edges.iter().zip(&l.edges) {
        let (a, b) = (l.nodes[e.from], l.nodes[e.to]);
        assert!(b.x > a.x + a.w, "link {} -> {} doesn't point right", e.from, e.to);
        assert!(route.points.windows(2).all(|p| p[1].0 >= p[0].0), "link {} -> {} turns back", e.from, e.to);
    }
}

#[test]
fn layouts_keep_boxes_apart_and_links_pointing_right() {
    check_layout(&quote());
    for seed in 0..40 {
        check_layout(&generated(5 + (seed as usize * 7) % 60, seed));
    }
}

#[test]
fn simple_shapes_have_no_crossings() {
    assert_eq!(layout(&quote()).crossings, 0);
}

#[test]
fn a_500_node_plan_is_laid_out() {
    let view = generated(500, 7);
    check_layout(&view);
    let svg = to_svg(&view, &layout(&view));
    assert!(svg.len() > 50_000);
}
