//! The book's plan diagrams are drawn from the book's plans by the same
//! `graph` command a service has, and fail this test when a plan changes
//! without its diagram. Set `FORKLINE_UPDATE_GOLDEN=1` to redraw them.

#![allow(missing_docs, clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::{Path, PathBuf};

use forkline_docs_snippets::registry;
use forkline_server::cli::{App, GraphFormat};

#[test]
fn the_books_plan_diagrams_match_the_plans() {
    let here = Path::new(env!("CARGO_MANIFEST_DIR"));
    let app = App::new(registry().unwrap());
    for plan in ["quote", "notify", "price", "checkout"] {
        let svg = app
            .graph(Some(&here.join("server.toml")), &here.join("plans.toml"), None, plan, GraphFormat::Svg, false)
            .unwrap_or_else(|e| panic!("{plan}: {e:?}"));
        let path: PathBuf = here.join("../src/images/plans").join(format!("{plan}.svg"));
        if std::env::var_os("FORKLINE_UPDATE_GOLDEN").is_some() {
            std::fs::write(&path, &svg).unwrap();
            continue;
        }
        let stored = std::fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("{}: {e}; run with FORKLINE_UPDATE_GOLDEN=1", path.display()));
        assert!(stored == svg, "{} is out of date; run with FORKLINE_UPDATE_GOLDEN=1 and review it", path.display());
    }
}
