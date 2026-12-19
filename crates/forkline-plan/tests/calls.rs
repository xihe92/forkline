//! The load-time checks for called plans and `call` and `for_each` nodes:
//! each rule with a plan it accepts and one it rejects, by its message.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]

use bytes::Bytes;
use forkline_core::{
    Branch, Build, BuildError, Ctx, Decode, Encode, Module, NoConfig, NodeError, PlanError, Registry, Reply, Terminal,
};
use forkline_macros::interface;
use forkline_plan::{PlansFile, compile_all};

#[derive(Clone, Debug)]
pub struct Item(#[allow(dead_code)] String);
#[derive(Clone, Debug)]
pub struct Tier(#[allow(dead_code)] u8);
#[derive(Clone, Debug)]
pub struct Line(#[allow(dead_code)] i64);
#[derive(Clone, Debug)]
pub struct Coupon;

macro_rules! module {
    ($name:ident, $io:ident { $($body:tt)* }) => {
        interface! {
            #[forkline(crate = forkline_core)]
            pub struct $io { $($body)* }
        }
        struct $name;
        impl Build for $name {
            type Config = NoConfig;
            fn build(_: NoConfig) -> Result<Self, BuildError> {
                Ok($name)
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

module!(Priced, PricedIo { read item: Item, read tier: Tier, engraved line: Line });
module!(Backorder, BackorderIo { read item: Item, engraved line: Line });
module!(Note, NoteIo { read item: Item, engraved note: String });
module!(NeedsCoupon, NeedsCouponIo { read item: Item, read tier: Tier, read coupon: Coupon, engraved line: Line });
module!(Rewrite, RewriteIo { tentative item: Item, engraved line: Line });
module!(Total, TotalIo { read lines: Vec<Line>, engraved total: i64 });

interface! {
    #[forkline(crate = forkline_core)]
    pub struct StockIo { read item: Item }
}
struct Stock;
impl Build for Stock {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Stock)
    }
}
impl Branch for Stock {
    type Io<'a> = StockIo<'a>;
    fn choose(&self, _: &Ctx, _: StockIo<'_>) -> Result<&'static str, NodeError> {
        Ok("stock")
    }
}

interface! {
    #[forkline(crate = forkline_core)]
    pub struct OrderIo { engraved items: Vec<Item>, engraved tier: Tier }
}
struct Dec;
impl Build for Dec {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Dec)
    }
}
impl Decode for Dec {
    type Io<'a> = OrderIo<'a>;
    fn decode(&self, _: &Ctx, _: &Bytes, _: OrderIo<'_>) -> Result<(), NodeError> {
        Ok(())
    }
}

interface! {
    #[forkline(crate = forkline_core)]
    pub struct TextOrderIo { engraved items: Vec<Item>, engraved tier: String }
}
/// Decodes the tier as text: the wrong type for `price_item`.
struct TextDec;
impl Build for TextDec {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(TextDec)
    }
}
impl Decode for TextDec {
    type Io<'a> = TextOrderIo<'a>;
    fn decode(&self, _: &Ctx, _: &Bytes, _: TextOrderIo<'_>) -> Result<(), NodeError> {
        Ok(())
    }
}

interface! {
    #[forkline(crate = forkline_core)]
    pub struct TotalOutIo { read total: i64 }
}
struct Enc;
impl Build for Enc {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Enc)
    }
}
impl Encode for Enc {
    type Io<'a> = TotalOutIo<'a>;
    fn encode(&self, _: &Ctx, _: TotalOutIo<'_>) -> Result<Reply, NodeError> {
        Ok(Reply::ok(""))
    }
}

struct Err0;
impl Build for Err0 {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Err0)
    }
}
impl Terminal for Err0 {
    type Io<'a> = forkline_core::Empty<'a>;
    fn respond(&self, _: &Ctx, _: Self::Io<'_>, e: &PlanError) -> Result<Reply, NodeError> {
        Ok(Reply::error(e.kind, e.to_string()))
    }
}

fn registry() -> Registry {
    Registry::builder()
        .decode::<Dec>("Dec")
        .decode::<TextDec>("TextDec")
        .branch::<Stock>("Stock")
        .module::<Priced>("Priced")
        .module::<Backorder>("Backorder")
        .module::<Note>("Note")
        .module::<NeedsCoupon>("NeedsCoupon")
        .module::<Rewrite>("Rewrite")
        .module::<Total>("Total")
        .encode::<Enc>("Enc")
        .terminal::<Err0>("Err0")
        .build()
        .unwrap()
}

/// The book's cart example: `quote` calls `price_cart`, which runs
/// `price_item` per item.
const CART: &str = r#"
[plans.price_item]
inputs  = ["item", "tier"]
outputs = ["line"]
root = "stock"
links = ["stock -> priced : stock", "stock -> backorder : backorder"]
[plans.price_item.nodes]
stock     = { module = "Stock" }
priced    = { module = "Priced" }
backorder = { module = "Backorder" }

[plans.price_cart]
inputs  = ["items", "tier"]
outputs = ["total"]
root = "each"
links = ["each -> sum"]
[plans.price_cart.nodes]
each = { for_each = "items", as = "item", plan = "price_item", inputs = { tier = "tier" },
         outputs = { line = "lines" }, concurrency = 8 }
sum  = { module = "Total" }

[plans.quote]
root = "decode"
terminal = "error"
links = ["decode -> price", "price -> encode"]
[plans.quote.nodes]
decode = { module = "Dec" }
price  = { call = "price_cart", inputs = { items = "items", tier = "tier" }, outputs = { total = "total" } }
encode = { module = "Enc" }
error  = { module = "Err0" }
"#;

fn errors(text: &str) -> Vec<String> {
    match compile_all(&PlansFile::from_toml_str(text).unwrap(), &registry()) {
        Ok(_) => Vec::new(),
        Err(d) => d.0.iter().map(ToString::to_string).collect(),
    }
}

/// `text` is rejected with a message containing `want`.
#[track_caller]
fn rejected(text: &str, want: &str) {
    let e = errors(text);
    assert!(e.iter().any(|m| m.contains(want)), "wanted a message with {want:?}, got {e:#?}");
}

#[test]
fn the_cart_example_is_accepted() {
    assert_eq!(errors(CART), Vec::<String>::new());
    let plans = compile_all(&PlansFile::from_toml_str(CART).unwrap(), &registry()).unwrap();
    let item = &plans["price_item"];
    assert!(item.is_called());
    assert_eq!(item.inputs.iter().map(|(k, _)| &**k).collect::<Vec<_>>(), ["item", "tier"]);
    let cart = &plans["price_cart"];
    let each = cart.nodes.iter().find(|n| &*n.name == "each").unwrap();
    let call = each.call.as_ref().unwrap();
    assert_eq!(&*call.plan, "price_item");
    assert_eq!(call.each.as_ref().unwrap().concurrency, 8);
    let lines = cart.keys.slot("lines").and_then(|s| cart.keys.info(s)).unwrap();
    assert!(lines.type_name.ends_with("Vec<calls::Line>"), "{}", lines.type_name);
}

#[test]
fn a_called_plan_has_no_decode_encode_or_terminal_node_and_a_served_plan_no_inputs() {
    let text = CART.replace(r#"backorder = { module = "Backorder" }"#, r#"backorder = { module = "Enc" }"#);
    rejected(&text, "plan `price_item`, node `backorder`: a called plan has no encode node");
    let text = CART.replace("[plans.quote]\n", "[plans.quote]\ninputs = [\"tier\"]\n");
    rejected(&text, "plan `quote`: a served plan (one with a terminal) has no `inputs` or `outputs`");
}

#[test]
fn every_key_a_node_needs_is_an_input_or_engraved_before_it() {
    let text = CART.replace(r#"priced    = { module = "Priced" }"#, r#"priced    = { module = "NeedsCoupon" }"#);
    rejected(&text, "plan `price_item`, node `priced`: reads `coupon`, but");
    // The same read, with the coupon an input: accepted.
    let text = text
        .replace(r#"inputs  = ["item", "tier"]"#, r#"inputs  = ["item", "tier", "coupon"]"#)
        .replace(r#"inputs = { tier = "tier" },"#, r#"inputs = { tier = "tier", coupon = "coupon" },"#)
        .replace(r#"inputs  = ["items", "tier"]"#, r#"inputs  = ["items", "tier", "coupon"]"#)
        .replace(
            r#"inputs = { items = "items", tier = "tier" }"#,
            r#"inputs = { items = "items", tier = "tier", coupon = "coupon" }"#,
        );
    // ...except that `quote` has no coupon to pass.
    rejected(&text, "plan `quote`, node `price`: reads `coupon`, but");
}

#[test]
fn nothing_in_a_called_plan_may_change_an_input() {
    let text = CART.replace(r#"backorder = { module = "Backorder" }"#, r#"backorder = { module = "Rewrite" }"#);
    rejected(&text, "plan `price_item`, node `backorder`: writes `item`, an input of this plan");
}

#[test]
fn every_output_is_engraved_on_every_path_to_the_end() {
    let text = CART.replace(r#"backorder = { module = "Backorder" }"#, r#"backorder = { module = "Note" }"#);
    rejected(&text, "plan `price_item`: output `line` may be missing at the end: when `stock` picks `backorder`");
}

#[test]
fn leaves_that_can_run_together_must_meet_before_the_end() {
    // A fork in place of the branch: both arms run, and both end the plan.
    let text = CART
        .replace(
            r#"links = ["stock -> priced : stock", "stock -> backorder : backorder"]"#,
            r#"links = ["fork -> priced", "fork -> backorder"]"#,
        )
        .replace(r#"root = "stock""#, r#"root = "fork""#)
        .replace(r#"stock     = { module = "Stock" }"#, r#"fork      = { module = "Note" }"#);
    rejected(
        &text,
        "plan `price_item`: the paths ending at `backorder` and `priced` can both run in one call (after fork `fork`)",
    );
}

#[test]
fn caller_keys_have_the_called_plans_types() {
    let text = CART.replace(r#"decode = { module = "Dec" }"#, r#"decode = { module = "TextDec" }"#);
    rejected(&text, "input `tier` is `calls::Tier` in `price_cart`, but `tier` is `alloc::string::String` here");
}

#[test]
fn a_for_each_list_is_a_vec_of_the_element_type() {
    let text = CART.replace(r#"each = { for_each = "items","#, r#"each = { for_each = "tier","#);
    rejected(&text, "`tier` is `calls::Tier` here, not a list of `calls::Item`");
}

#[test]
fn every_input_is_passed_and_every_name_exists() {
    let text = CART.replace(r#"inputs = { tier = "tier" },"#, "");
    rejected(&text, "plan `price_cart`, node `each`: `price_item` needs input `tier`; pass it in `inputs`");
    let text = CART.replace(r#"outputs = { line = "lines" }"#, r#"outputs = { cost = "lines" }"#);
    rejected(&text, "`price_item` has no output `cost`");
    let text = CART.replace(r#"as = "item""#, r#"as = "thing""#);
    rejected(&text, "`as = \"thing\"`, but `price_item` has no input `thing`");
    let text = CART.replace(r#"outputs = ["line"]"#, r#"outputs = ["line", "receipt"]"#);
    rejected(&text, "plan `price_item`: output `receipt` is not written by any node");
}

#[test]
fn calls_form_no_cycle_and_name_called_plans() {
    // price_item calls price_cart, which calls price_item.
    let text = CART.replace(
        r#"backorder = { module = "Backorder" }"#,
        r#"backorder = { call = "price_cart", inputs = { items = "items", tier = "tier" }, outputs = { total = "total" } }"#,
    );
    rejected(&text, "the calls form a cycle: `price_cart` calls `price_item` calls `price_cart`");
    let text = CART.replace(r#"call = "price_cart""#, r#"call = "price_kart""#);
    rejected(&text, "plan `quote`, node `price`: runs plan `price_kart`, which is not in this file");
    let text = CART.replace(r#"plan = "price_item""#, r#"plan = "quote""#);
    rejected(&text, "runs plan `quote`, which is served (it has a terminal)");
}
