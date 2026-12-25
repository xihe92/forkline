//! The shipped files pass every check `serve` runs at startup, and `quote`
//! stays the orders example's, so the soak's numbers still compare with
//! earlier soaks.

#![allow(missing_docs, clippy::unwrap_used)]

use std::path::Path;

use forkline_server::cli::App;

#[test]
fn shipped_plans_pass_every_check() {
    App::new(forkline_soak::registry().unwrap()).assert_files_valid(
        Some(Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/server.toml"))),
        concat!(env!("CARGO_MANIFEST_DIR"), "/plans.toml"),
        Some(Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/services.toml"))),
    );
}

#[test]
fn quote_is_the_orders_example_s() {
    let plan = |text: &str| toml::from_str::<toml::Table>(text).unwrap()["plans"]["quote"].clone();
    assert_eq!(plan(include_str!("../plans.toml")), plan(include_str!("../../orders/plans.toml")));
}
