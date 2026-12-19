//! The plans in `checks.toml` each show one plan check. This test loads each
//! plan on its own, and compares what the checks report, and the plan's
//! diagram, with the files the book's "Plan checks by example" page
//! includes. Set `FORKLINE_UPDATE_GOLDEN=1` to rewrite them.

#![allow(missing_docs, clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::Path;

use forkline::NodeKind;
use forkline::plan::{GraphKind, GraphView, PlansFile, compile, layout, to_svg};
use forkline_docs_snippets::checks::registry;

/// Each example and whether the checks accept it.
const EXAMPLES: &[(&str, bool)] = &[
    ("branch_meets", true),
    ("fork_meets", false),
    ("nested_branches", true),
    ("erased_after", false),
    ("one_arm_writes", false),
    ("fork_writes", true),
    ("fork_erases", false),
    ("writer_may_stop", false),
    ("two_engravings", false),
    ("one_write_two_routes", true),
    ("multibranch", false),
    ("partial_join", false),
    ("join_reads", false),
    ("each_choice", true),
    ("tentative_first", true),
    ("join_settles", true),
    ("goes_round", false),
    ("dead_end_arm", true),
    ("called_reads_input", true),
    ("called_writes_input", false),
    ("called_output_missing", false),
    ("called_two_ends", false),
];

fn golden(path: &Path, text: &str) {
    if std::env::var_os("FORKLINE_UPDATE_GOLDEN").is_some() {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
        return;
    }
    let stored = std::fs::read_to_string(path)
        .unwrap_or_else(|e| panic!("{}: {e}; run with FORKLINE_UPDATE_GOLDEN=1", path.display()));
    assert!(stored == text, "{} is out of date; run with FORKLINE_UPDATE_GOLDEN=1 and review it", path.display());
}

#[test]
fn each_example_is_checked_and_drawn_as_the_book_shows() {
    let here = Path::new(env!("CARGO_MANIFEST_DIR"));
    let file = PlansFile::load(here.join("checks.toml")).unwrap();
    let registry = registry().unwrap();
    let listed: Vec<&str> = EXAMPLES.iter().map(|(name, _)| *name).collect();
    let mut in_file: Vec<&str> = file.plans.keys().map(String::as_str).collect();
    in_file.sort_unstable();
    let mut sorted = listed.clone();
    sorted.sort_unstable();
    assert_eq!(in_file, sorted, "checks.toml and EXAMPLES list different plans");

    for &(name, accepted) in EXAMPLES {
        let plan = &file.plans[name];
        let report = match compile(name, plan, &registry) {
            Ok(compiled) => {
                assert!(accepted, "{name} is accepted, but EXAMPLES says it is rejected");
                let mut lines = vec!["accepted".to_owned()];
                lines.extend(compiled.warnings.iter().map(|w| format!("warning: {w}")));
                lines
            }
            Err(problems) => {
                assert!(!accepted, "{name} is rejected, but EXAMPLES says it is accepted:\n{problems}");
                problems.iter().map(|p| format!("error: {p}")).collect()
            }
        };
        golden(&here.join("checks").join(format!("{name}.txt")), &(report.join("\n") + "\n"));

        // Rejected plans can't be described, so the view is drawn from the
        // file, with each node's kind taken from its module.
        let mut view = GraphView::from_config(name, plan).unwrap();
        for node in &mut view.nodes {
            let node_cfg = &plan.nodes[&node.name];
            let Some(module) = node_cfg.module.as_deref() else {
                node.kind = GraphKind::Module; // a call or for_each node
                continue;
            };
            node.kind = match registry.get(module).unwrap().kind() {
                NodeKind::Decode => GraphKind::Decode,
                NodeKind::Module => GraphKind::Module,
                NodeKind::Branch => GraphKind::Branch,
                NodeKind::MultiBranch => GraphKind::MultiBranch,
                NodeKind::Join => GraphKind::Join,
                NodeKind::Encode => GraphKind::Encode,
                NodeKind::Terminal => GraphKind::Terminal,
            };
        }
        golden(&here.join("../src/images/checks").join(format!("{name}.svg")), &to_svg(&view, &layout(&view)));
    }
}
