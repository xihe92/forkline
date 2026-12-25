//! An order quote service: price an order and quote its delivery at the same
//! time, then add them up.
//!
//! ```text
//! decode ─┬─ price ───────────────────────────────────┐
//!         └─ route ─┬─ standard ─┐                    ├─ total ── reply
//!                   └─ express ──┴─ eta ──────────────┘
//! ```
//!
//! `price` asks the prices backend for the order's items, while `route`
//! picks the delivery speed and that arm asks the shipping backend for a
//! rate. The arms of `route` meet at `eta`, an ordinary node (one arm runs),
//! and `total` joins the two paths of the fork.
//!
//! The request is JSON:
//! `{"items": [{"sku": "tea", "qty": 2}], "delivery": "standard" | "express", "postcode": "10115"}`.

#![forbid(unsafe_code)]

use bytes::Bytes;
use forkline::{
    Branch, Build, BuildContext, BuildError, Ctx, Decode, Empty, Encode, Join, Module, NoConfig, NodeError, PlanError,
    Registry, RegistryError, Reply, Terminal,
};
use forkline_services::HttpClient;
use serde::{Deserialize, Serialize};

/// One line of an order.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct Item {
    /// Stock-keeping unit.
    pub sku: String,
    /// How many.
    pub qty: u32,
}

forkline::interface! {
    /// What the decoder extracts from the request.
    pub struct OrderIo {
        engraved items:    Vec<Item>,
        engraved delivery: String,
        engraved postcode: String,
    }
}

forkline::interface! {
    /// Pricing reads the items and writes the subtotal.
    pub struct PriceIo {
        read     items:          Vec<Item>,
        engraved subtotal_cents: u64,
    }
}

forkline::interface! {
    /// The branch reads the delivery speed.
    pub struct RouteIo {
        read delivery: String,
    }
}

forkline::interface! {
    /// A shipping quote for the postcode.
    pub struct ShippingIo {
        read     postcode:       String,
        engraved shipping_cents: u64,
        engraved days:           u32,
    }
}

forkline::interface! {
    /// The delivery date's offset, from the quoted days.
    pub struct EtaIo {
        read     days:       u32,
        engraved arrives_in: String,
    }
}

forkline::interface! {
    /// The join adds up what each path priced.
    pub struct TotalIo {
        read     subtotal_cents: Option<u64>,
        read     shipping_cents: Option<u64>,
        engraved total_cents:    u64,
    }
}

forkline::interface! {
    /// The encoder reads the quote.
    pub struct ReplyIo {
        read delivery:       String,
        read subtotal_cents: u64,
        read shipping_cents: u64,
        read total_cents:    u64,
        read arrives_in:     String,
    }
}

#[derive(Deserialize)]
struct Order {
    items: Vec<Item>,
    #[serde(default = "default_delivery")]
    delivery: String,
    #[serde(default)]
    postcode: String,
}

fn default_delivery() -> String {
    "standard".into()
}

/// Parses the JSON order.
#[derive(Debug)]
pub struct OrderDecoder;

impl Build for OrderDecoder {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}

impl Decode for OrderDecoder {
    type Io<'a> = OrderIo<'a>;
    fn decode(&self, _cx: &Ctx, body: &Bytes, mut io: OrderIo<'_>) -> Result<(), NodeError> {
        let order: Order =
            serde_json::from_slice(body).map_err(|e| NodeError::bad_request(format!("invalid order: {e}")))?;
        if order.items.is_empty() {
            return Err(NodeError::bad_request("an order needs at least one item"));
        }
        io.set_items(order.items);
        io.set_delivery(order.delivery);
        io.set_postcode(order.postcode);
        Ok(())
    }
}

/// Config for the modules that call a backend: which service to use.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServiceConfig {
    /// Service name in `services.toml`.
    pub service: String,
}

// ANCHOR: lookup
/// `GET /prices/{sku,sku,...}`: one price per line, `sku cents`.
#[derive(Debug)]
pub struct Pricing {
    client: HttpClient,
}

impl Build for Pricing {
    type Config = ServiceConfig;
    fn build_with(config: ServiceConfig, cx: &BuildContext<'_>) -> Result<Self, BuildError> {
        Ok(Self { client: cx.service(&config.service)? })
    }
}

impl Module for Pricing {
    type Io<'a> = PriceIo<'a>;
    async fn call(&self, cx: &Ctx, mut io: PriceIo<'_>) -> Result<(), NodeError> {
        let items = io.items().clone();
        if items.iter().any(|i| i.sku.is_empty() || !i.sku.chars().all(|c| c.is_ascii_alphanumeric())) {
            return Err(NodeError::bad_request("every `sku` must be letters and digits"));
        }
        let skus: Vec<&str> = items.iter().map(|i| i.sku.as_str()).collect();
        let text = self.client.get(cx, format!("/prices/{}", skus.join(","))).await?.error_for_status()?.text()?;
        let mut subtotal = 0;
        for item in &items {
            let cents = text
                .lines()
                .find_map(|line| line.strip_prefix(&item.sku)?.trim().parse::<u64>().ok())
                .ok_or_else(|| NodeError::msg(format!("no price for `{}`", item.sku)))?;
            subtotal += cents * u64::from(item.qty);
        }
        io.set_subtotal_cents(subtotal);
        Ok(())
    }
}
// ANCHOR_END: lookup

/// Picks the arm for the delivery speed.
#[derive(Debug)]
pub struct ByDelivery;

impl Build for ByDelivery {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}

impl Branch for ByDelivery {
    type Io<'a> = RouteIo<'a>;
    fn choose(&self, _cx: &Ctx, io: RouteIo<'_>) -> Result<&'static str, NodeError> {
        match io.delivery().as_str() {
            "standard" => Ok("standard"),
            "express" => Ok("express"),
            other => Err(NodeError::bad_request(format!("`delivery` must be standard or express, got {other:?}"))),
        }
    }
}

/// Settings for [`Shipping`].
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShippingConfig {
    /// Service name in `services.toml`.
    pub service: String,
    /// `standard` or `express`.
    pub speed: String,
}

/// `GET /shipping/{speed}/{postcode}`: `cents days`.
#[derive(Debug)]
pub struct Shipping {
    client: HttpClient,
    speed: String,
}

impl Build for Shipping {
    type Config = ShippingConfig;
    fn build_with(config: ShippingConfig, cx: &BuildContext<'_>) -> Result<Self, BuildError> {
        Ok(Self { client: cx.service(&config.service)?, speed: config.speed })
    }
}

impl Module for Shipping {
    type Io<'a> = ShippingIo<'a>;
    async fn call(&self, cx: &Ctx, mut io: ShippingIo<'_>) -> Result<(), NodeError> {
        let postcode = io.postcode().clone();
        if postcode.is_empty() || !postcode.chars().all(|c| c.is_ascii_digit()) {
            return Err(NodeError::bad_request("`postcode` must be digits"));
        }
        let text =
            self.client.get(cx, format!("/shipping/{}/{postcode}", self.speed)).await?.error_for_status()?.text()?;
        let mut parts = text.split_whitespace().map(str::parse::<u64>);
        let (Some(Ok(cents)), Some(Ok(days))) = (parts.next(), parts.next()) else {
            return Err(NodeError::msg(format!("unexpected shipping quote `{text}`")));
        };
        io.set_shipping_cents(cents);
        io.set_days(u32::try_from(days).unwrap_or(u32::MAX));
        Ok(())
    }
}

/// Words for the delivery estimate. The branch's arms meet here.
#[derive(Debug)]
pub struct Eta;

impl Build for Eta {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}

impl Module for Eta {
    type Io<'a> = EtaIo<'a>;
    async fn call(&self, _cx: &Ctx, mut io: EtaIo<'_>) -> Result<(), NodeError> {
        let days = *io.days();
        io.set_arrives_in(if days == 1 { "1 day".into() } else { format!("{days} days") });
        Ok(())
    }
}

/// Adds up the subtotal from one path and the shipping from the other.
#[derive(Debug)]
pub struct Total;

impl Build for Total {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}

impl Join for Total {
    type Io<'a> = TotalIo<'a>;
    fn on_path(&self, _cx: &Ctx, path: &TotalIo<'_>, mut merged: TotalIo<'_>) -> Result<(), NodeError> {
        let add = path.subtotal_cents().copied().unwrap_or(0) + path.shipping_cents().copied().unwrap_or(0);
        if let Some(total) = merged.total_cents_or_default() {
            *total += add;
        }
        Ok(())
    }
}

#[derive(Serialize)]
struct Quote<'a> {
    delivery: &'a str,
    subtotal_cents: u64,
    shipping_cents: u64,
    total_cents: u64,
    arrives_in: &'a str,
}

/// Encodes the quote as JSON.
#[derive(Debug)]
pub struct QuoteEncoder;

impl Build for QuoteEncoder {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}

fn json_header() -> (http::HeaderName, http::HeaderValue) {
    (http::header::CONTENT_TYPE, http::HeaderValue::from_static("application/json"))
}

impl Encode for QuoteEncoder {
    type Io<'a> = ReplyIo<'a>;
    fn encode(&self, _cx: &Ctx, io: ReplyIo<'_>) -> Result<Reply, NodeError> {
        let quote = Quote {
            delivery: io.delivery(),
            subtotal_cents: *io.subtotal_cents(),
            shipping_cents: *io.shipping_cents(),
            total_cents: *io.total_cents(),
            arrives_in: io.arrives_in(),
        };
        let (name, value) = json_header();
        Ok(Reply::ok(serde_json::to_vec(&quote)?).with_header(name, value))
    }
}

#[derive(Serialize)]
struct Failure<'a> {
    error: &'a str,
    node: &'a str,
    message: &'a str,
}

/// Encodes a failure as JSON with the matching status.
#[derive(Debug)]
pub struct ErrorEncoder;

impl Build for ErrorEncoder {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}

impl Terminal for ErrorEncoder {
    type Io<'a> = Empty<'a>;
    fn respond(&self, _cx: &Ctx, _io: Empty<'_>, error: &PlanError) -> Result<Reply, NodeError> {
        let body =
            serde_json::to_vec(&Failure { error: error.kind.as_str(), node: &error.node, message: &error.message })?;
        let (name, value) = json_header();
        Ok(Reply::error(error.kind, body).with_header(name, value))
    }
}

/// The fake backend `orders-backend` serves: `/prices/{sku,sku,...}` answers
/// one `sku cents` line per item, and `/shipping/{speed}/{postcode}` answers
/// `cents days`.
pub mod backend {
    use axum::Router;
    use axum::extract::Path;
    use axum::routing::get;

    /// A made-up but stable price for a SKU, in cents.
    pub fn price(sku: &str) -> u64 {
        sku.bytes().map(u64::from).sum::<u64>() % 900 + 100
    }

    /// The shipping quote for a speed and postcode: cents and days.
    pub fn shipping(speed: &str, postcode: &str) -> (u64, u32) {
        let zone = postcode.bytes().next().map_or(0, |b| u64::from(b.saturating_sub(b'0')));
        match speed {
            "express" => (1200 + 50 * zone, 1),
            _ => (450 + 20 * zone, 3),
        }
    }

    async fn prices(Path(skus): Path<String>) -> String {
        skus.split(',').map(|sku| format!("{sku} {}\n", price(sku))).collect()
    }

    async fn quote(Path((speed, postcode)): Path<(String, String)>) -> String {
        let (cents, days) = shipping(&speed, &postcode);
        format!("{cents} {days}")
    }

    /// Both routes.
    pub fn router() -> Router {
        Router::new().route("/prices/{skus}", get(prices)).route("/shipping/{speed}/{postcode}", get(quote))
    }
}

/// Every module in this application.
pub fn registry() -> Result<Registry, RegistryError> {
    Registry::builder()
        .decode::<OrderDecoder>("OrderDecoder")
        .module::<Pricing>("Pricing")
        .branch::<ByDelivery>("ByDelivery")
        .module::<Shipping>("Shipping")
        .module::<Eta>("Eta")
        .join::<Total>("Total")
        .encode::<QuoteEncoder>("QuoteEncoder")
        .terminal::<ErrorEncoder>("ErrorEncoder")
        .build()
}
