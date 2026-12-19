//! A compiled plan described as data.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]

use bytes::Bytes;
use forkline_core::{
    Build, BuildContext, BuildError, Ctx, Decode, Empty, Encode, Module, NoConfig, NodeError, PlanError, Pool,
    Registry, Reply, ServiceRegistry, Terminal,
};
use forkline_macros::interface;
use forkline_plan::{DescribeOptions, PlansFile, compile_with, describe};

interface! {
    #[forkline(crate = forkline_core)]
    pub struct DecodeIo { tentative body: Bytes }
}
interface! {
    #[forkline(crate = forkline_core)]
    pub struct PriceIo { read body: Option<Bytes>, engraved price: Vec<u64> }
}
interface! {
    #[forkline(crate = forkline_core)]
    pub struct ReplyIo { read price: Option<Vec<u64>>, erased body: Bytes }
}

struct Dec;
impl Build for Dec {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Decode for Dec {
    type Io<'a> = DecodeIo<'a>;
    fn decode(&self, _: &Ctx, body: &Bytes, mut io: DecodeIo<'_>) -> Result<(), NodeError> {
        io.set_body(body.clone());
        Ok(())
    }
}

/// Resolves a service and a pool while it is built.
#[allow(dead_code)]
struct Price(u32, Pool);
#[derive(serde::Deserialize)]
struct PriceConfig {
    #[allow(dead_code)]
    token: String,
}
impl Build for Price {
    type Config = PriceConfig;
    fn build_with(_: PriceConfig, cx: &BuildContext<'_>) -> Result<Self, BuildError> {
        Ok(Self(cx.service::<u32>("rates")?, cx.pool("pricing")?))
    }
}
impl Module for Price {
    type Io<'a> = PriceIo<'a>;
    async fn call(&self, _: &Ctx, _: PriceIo<'_>) -> Result<(), NodeError> {
        Ok(())
    }
}

struct Enc;
impl Build for Enc {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Encode for Enc {
    type Io<'a> = ReplyIo<'a>;
    fn encode(&self, _: &Ctx, _: ReplyIo<'_>) -> Result<Reply, NodeError> {
        Ok(Reply::ok(""))
    }
}

struct Audit;
impl Build for Audit {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Module for Audit {
    type Io<'a> = Empty<'a>;
    async fn call(&self, _: &Ctx, _: Empty<'_>) -> Result<(), NodeError> {
        Ok(())
    }
}

struct Err0;
impl Build for Err0 {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}
impl Terminal for Err0 {
    type Io<'a> = Empty<'a>;
    fn respond(&self, _: &Ctx, _: Empty<'_>, e: &PlanError) -> Result<Reply, NodeError> {
        Ok(Reply::error(e.kind, e.message.clone()))
    }
}

const PLAN: &str = r#"
    [plans.quote]
    root = "decode"
    terminal = "error"
    time_budget_ms = 80
    on_conflict = "drop"
    links = ["decode -> price", "decode -> audit", "price -> encode"]
    [plans.quote.nodes]
    decode = { module = "Dec" }
    price  = { module = "Price", rename = { price = "total" }, config = { token = "secret" } }
    audit  = { module = "Audit" }
    encode = { module = "Enc", rename = { price = "total" } }
    error  = { module = "Err" }
"#;

fn compiled() -> forkline_plan::CompiledPlan {
    let registry = Registry::builder()
        .decode::<Dec>("Dec")
        .module::<Price>("Price")
        .module::<Audit>("Audit")
        .encode::<Enc>("Enc")
        .terminal::<Err0>("Err")
        .build()
        .unwrap();
    let services = ServiceRegistry::new().with("rates", 7u32).with_pool("pricing", Pool::new("pricing", 1, 4).unwrap());
    let file = PlansFile::from_toml_str(PLAN).unwrap();
    compile_with("quote", &file.plans["quote"], &registry, &services).unwrap()
}

#[test]
fn a_plan_is_described_with_contracts_lineage_and_what_it_uses() {
    let d = describe(&compiled(), DescribeOptions::default());
    assert_eq!((d.name.as_str(), d.time_budget_ms, d.on_conflict), ("quote", 80, "drop"));
    assert_eq!((d.root.as_str(), d.terminal.as_deref()), ("decode", Some("error")));
    assert_eq!(d.detached, ["audit"]);

    let price = d.nodes.iter().find(|n| n.name == "price").unwrap();
    assert_eq!((price.module.as_str(), price.kind), ("Price", "module"));
    assert_eq!(price.services, ["rates"]);
    assert_eq!(price.pools, ["pricing"]);
    assert_eq!(price.config, None, "config tables are left out by default");
    let total = price.contract.iter().find(|k| k.key == "total").unwrap();
    assert_eq!((total.access, total.type_name.as_str()), ("engraved", "Vec<u64>"));
    assert_eq!(total.type_path, "alloc::vec::Vec<u64>");
    assert_eq!(total.module_key, Some("price"), "renamed keys name the module's own key");
    assert!(price.contract.iter().find(|k| k.key == "body").unwrap().module_key.is_none());

    let edges: Vec<_> = d.edges.iter().map(|e| (e.from.as_str(), e.to.as_str())).collect();
    assert_eq!(edges, [("decode", "price"), ("decode", "audit"), ("price", "encode")]);

    let body = d.keys.iter().find(|k| k.key == "body").unwrap();
    assert_eq!(body.written_by, ["decode"]);
    assert_eq!(body.read_by, ["price"]);
    assert_eq!(body.erased_by, ["encode"]);
    let total = d.keys.iter().find(|k| k.key == "total").unwrap();
    assert_eq!(
        (total.written_by.as_slice(), total.read_by.as_slice()),
        (&["price".to_owned()][..], &["encode".to_owned()][..])
    );
}

#[test]
fn config_tables_appear_only_when_asked_for() {
    let d = describe(&compiled(), DescribeOptions { show_config: true });
    let price = d.nodes.iter().find(|n| n.name == "price").unwrap();
    let config = price.config.as_ref().unwrap();
    assert_eq!(config.get("token").and_then(toml::Value::as_str), Some("secret"));
    let price_json = |d: &forkline_plan::PlanDescription| {
        let json = serde_json::to_value(d).unwrap();
        json["nodes"].as_array().unwrap().iter().find(|n| n["name"] == "price").unwrap().clone()
    };
    assert_eq!(price_json(&d)["config"]["token"], "secret");
    assert!(price_json(&describe(&compiled(), DescribeOptions::default())).get("config").is_none());
}
