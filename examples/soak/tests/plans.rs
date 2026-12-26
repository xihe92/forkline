//! The shipped files pass every check `serve` runs at startup, and `quote`
//! stays the orders example's, so the soak's numbers still compare with
//! earlier soaks.

#![allow(missing_docs, clippy::unwrap_used)]

use std::path::Path;

use forkline_server::cli::App;
use forkline_services::ServiceKinds;

#[test]
fn shipped_plans_pass_every_check() {
    App::new(forkline_soak::registry().unwrap()).assert_files_valid(
        Some(Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/server.toml"))),
        concat!(env!("CARGO_MANIFEST_DIR"), "/plans.toml"),
        Some(Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/services.toml"))),
    );
}

#[test]
fn the_kafka_soak_s_plans_pass_every_check() {
    // As scripts/soak-kafka.sh puts them together.
    let dir = std::env::temp_dir().join(format!("forkline-soak-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let joined = |a: &str, b: &str| format!("{a}\n{b}");
    std::fs::write(dir.join("plans.toml"), joined(include_str!("../plans.toml"), include_str!("../kafka/plans.toml")))
        .unwrap();
    std::fs::write(
        dir.join("services.toml"),
        joined(include_str!("../services.toml"), include_str!("../kafka/services.toml")),
    )
    .unwrap();
    // Both groups, as the script writes them: a batch route must name a plan
    // whose one input is `records`, a record route a served plan.
    std::fs::write(
        dir.join("server.toml"),
        "[[kafka]]\nbrokers = \"127.0.0.1:9092\"\ngroup = \"g\"\nroutes = { \"soak-in\" = \"full\" }\nordering = \"key\"\n\
         [[kafka]]\nbrokers = \"127.0.0.1:9092\"\ngroup = \"g-batch\"\nroutes = { \"soak-in\" = \"full_batch\" }\n\
         batch = { max_records = 50, max_wait_ms = 100 }\n\
         [[grpc]]\naddr = \"127.0.0.1:18182\"\nmethods = { Stock = \"stock\" }\n[pools.cpu]\nthreads = 2\n",
    )
    .unwrap();
    App::new(forkline_soak::registry().unwrap())
        .service_kinds(ServiceKinds::default().register("kafka", forkline_kafka::producer))
        .source(forkline_kafka::source())
        .assert_files_valid(Some(&dir.join("server.toml")), dir.join("plans.toml"), Some(&dir.join("services.toml")));
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn quote_is_the_orders_example_s() {
    let plan = |text: &str| toml::from_str::<toml::Table>(text).unwrap()["plans"]["quote"].clone();
    assert_eq!(plan(include_str!("../plans.toml")), plan(include_str!("../../orders/plans.toml")));
}
