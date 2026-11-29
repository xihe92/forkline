//! How long laying out and drawing a plan takes, by plan size.
//!
//! `cargo bench -p forkline-plan --bench layout`
#![allow(missing_docs, clippy::unwrap_used)]

use std::hint::black_box;

use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use forkline_plan::{GraphEdge, GraphKind, GraphNode, GraphView, layout, to_svg};

/// Each node links from one to three of the six before it, from a fixed seed.
fn generated(nodes: usize) -> GraphView {
    let mut state = 7u64;
    let mut next = move |n: usize| {
        state = state.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
        ((state >> 33) as usize) % n.max(1)
    };
    let mut view = GraphView { title: "bench".into(), nodes: Vec::new(), edges: Vec::new(), root: 0, terminal: None };
    for i in 0..nodes {
        let kind = if i == 0 { GraphKind::Decode } else { GraphKind::Module };
        view.nodes.push(GraphNode {
            name: format!("node_{i}"),
            subtitle: format!("Module{}", i % 7),
            kind,
            spawn: false,
        });
        if i > 0 {
            let mut from: Vec<usize> = (0..1 + next(3)).map(|_| i.saturating_sub(1 + next(6))).collect();
            from.sort_unstable();
            from.dedup();
            view.edges.extend(from.into_iter().map(|f| GraphEdge { from: f, to: i, label: None, detached: false }));
        }
    }
    view
}

fn bench_layout(c: &mut Criterion) {
    let mut g = c.benchmark_group("layout_and_svg");
    for nodes in [10usize, 50, 500] {
        let view = generated(nodes);
        g.bench_with_input(BenchmarkId::from_parameter(nodes), &view, |b, view| {
            b.iter(|| black_box(to_svg(view, &layout(view))));
        });
    }
    g.finish();
}

criterion_group!(benches, bench_layout);
criterion_main!(benches);
