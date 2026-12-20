//! What a Kafka source accepts as a route's plan, in record and batch mode.
//! No broker needed: these are load-time checks.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]

use std::sync::Arc;

use bytes::Bytes;
use forkline_core::{
    Build, BuildError, Ctx, Decode, Module, NoConfig, NodeError, PlanError, Registry, Reply, Terminal,
};
use forkline_engine::Engine;
use forkline_kafka::{Ack, KafkaRecord};
use forkline_server::source::Source;

macro_rules! module {
    ($name:ident, $io:ident { $($body:tt)* }) => {
        forkline_macros::interface! {
            #[forkline(crate = forkline_core)]
            pub struct $io { $($body)* }
        }
        struct $name;
        impl Build for $name {
            type Config = NoConfig;
            fn build(_: NoConfig) -> Result<Self, BuildError> {
                Ok(Self)
            }
        }
        impl Module for $name {
            type Io<'a> = $io<'a>;
            async fn call(&self, _: &Ctx, _: $io<'_>) -> Result<(), NodeError> {
                Ok(())
            }
        }
    };
}

module!(Count, CountIo { read records: Vec<KafkaRecord>, engraved total: u64 });
module!(Texts, TextsIo { read records: Vec<String>, engraved total: u64 });
module!(Rows, RowsIo { read rows: Vec<KafkaRecord>, engraved total: u64 });

forkline_macros::interface! {
    #[forkline(crate = forkline_core)]
    pub struct BodyIo { engraved body: Bytes }
}
struct Dec;
impl Build for Dec {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Decode for Dec {
    type Io<'a> = BodyIo<'a>;
    fn decode(&self, _: &Ctx, body: &Bytes, mut io: BodyIo<'_>) -> Result<(), NodeError> {
        io.set_body(body.clone());
        Ok(())
    }
}
struct Answer;
impl Build for Answer {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Terminal for Answer {
    type Io<'a> = forkline_core::Empty<'a>;
    fn respond(&self, _: &Ctx, _: Self::Io<'_>, e: &PlanError) -> Result<Reply, NodeError> {
        Ok(Reply::error(e.kind, e.message.clone()))
    }
}

fn engine() -> Engine {
    let registry = Registry::builder()
        .decode::<Dec>("Dec")
        .module::<Count>("Count")
        .module::<Texts>("Texts")
        .module::<Rows>("Rows")
        .encode::<Ack>("Ack")
        .terminal::<Answer>("Answer")
        .build()
        .unwrap();
    let plans = r#"
        [plans.count]
        inputs = ["records"]
        root = "n"
        [plans.count.nodes]
        n = { module = "Count" }

        [plans.texts]
        inputs = ["records"]
        root = "n"
        [plans.texts.nodes]
        n = { module = "Texts" }

        [plans.rows]
        inputs = ["rows"]
        root = "n"
        [plans.rows.nodes]
        n = { module = "Rows" }

        [plans.served]
        root = "d"
        terminal = "e"
        links = ["d -> a"]
        [plans.served.nodes]
        d = { module = "Dec" }
        a = { module = "Ack" }
        e = { module = "Answer" }
    "#;
    Engine::new(Arc::new(registry), &forkline_plan::PlansFile::from_toml_str(plans).unwrap()).unwrap()
}

fn check(plan: &str, batch: bool) -> Result<Vec<String>, Vec<String>> {
    let batch = if batch { "batch = { max_records = 10, max_wait_ms = 100 }\n" } else { "" };
    let text = format!("[[kafka]]\nbrokers = \"b:9092\"\ngroup = \"g\"\nroutes = {{ t = \"{plan}\" }}\n{batch}");
    let table: toml::Table = toml::from_str(&text).unwrap();
    forkline_kafka::source().check(&table["kafka"], &engine())
}

#[test]
fn record_mode_runs_served_plans_and_batch_mode_called_plans_taking_records() {
    assert_eq!(check("served", false).unwrap(), ["served"]);
    assert_eq!(check("count", true).unwrap(), ["count"]);

    let e = check("count", false).unwrap_err();
    assert!(e[0].contains("plan `count` is a called plan; in record mode a source runs a served plan"), "{e:?}");
    let e = check("served", true).unwrap_err();
    assert!(e[0].contains("plan `served` is served; in batch mode a source runs a called plan"), "{e:?}");
    let e = check("rows", true).unwrap_err();
    assert!(e[0].contains("takes inputs [\"rows\"]; a batch plan takes one, `records`"), "{e:?}");
    let e = check("texts", true).unwrap_err();
    assert!(e[0].contains("`records` is `alloc::vec::Vec<alloc::string::String>`"), "{e:?}");
    let e = check("ghost", true).unwrap_err();
    assert!(e[0].contains("unknown plan `ghost`"), "{e:?}");
}

#[test]
fn a_group_may_have_one_section_only() {
    let section = |group: &str| {
        format!("[[kafka]]\nbrokers = \"b:9092\"\ngroup = \"{group}\"\nroutes = {{ t = \"served\" }}\nconsumers = 3\n")
    };
    let check = |text: String| {
        let table: toml::Table = toml::from_str(&text).unwrap();
        forkline_kafka::source().check(&table["kafka"], &engine())
    };
    assert!(check(section("a") + &section("b")).is_ok());
    let e = check(section("a") + &section("a")).unwrap_err();
    assert_eq!(e, ["group `a` is in two `[[kafka]]` sections; write one section, with `consumers` for more members"]);
}
