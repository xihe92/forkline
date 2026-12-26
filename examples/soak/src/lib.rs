//! The soak server's modules: the orders example's `quote`, and `full`, a
//! plan that uses every plan feature on every request and checks its own
//! answer.
//!
//! ```text
//! decode ─┬─ cart:     call price_cart ── for_each price_line (collect) ─────────┐
//! (spawn) ├─ route ─┬─ standard ─┐                                                │
//!         │         └─ express ──┴─ eta ─────────────────────────────────────────┤
//!         ├─ channels (multibranch, spawn) ─ email | sms | push ─ receipts ──────┤
//!         ├─ mirrors ─ a | b | c ─ first (partial join) ─────────────────────────┼─ collect ─ check ─ encode
//!         ├─ stock:    gRPC to this server's own `Stock` method ─────────────────┤
//!         ├─ fx:       execute_plan("fx"), falling back on its error reply ──────┘
//!         └─ audit     (detached: runs on after the reply)
//! ```
//!
//! A per-request seed (from the request id, or `seed` in the body) makes
//! every choice: the branch arm, the multibranch arms, the mirrors' delays,
//! and which runs fail on purpose. [`model`] works out from the order and the
//! seed alone what each path must produce, and `check` fails the request with
//! `soak check failed` when anything differs. Failures on purpose are
//! `bad_request`s, which the engine logs at debug, so a day of them doesn't
//! fill the log; any other failure is passed on, not mistaken for a planned
//! one.
//!
//! [`counters`] count what no metric shows (paths cancelled by a partial
//! join or a deadline, the rare cases), and the `stats` plan serves them so
//! the soak can check every case happened.

#![forbid(unsafe_code)]

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use forkline::{
    Branch, Build, BuildContext, BuildError, Ctx, Decode, ElementFailure, Empty, Encode, ErrorKind, Join, JoinStep,
    Module, MultiBranch, NoConfig, NodeError, PartialJoin, Pool, Registry, RegistryError, Reply, Status,
};
use forkline_orders::Item;
use forkline_services::{GrpcClient, HttpClient};
use serde::{Deserialize, Serialize};

/// What the plan must produce, worked out without the plan.
pub mod model {
    use forkline_orders::Item;
    use forkline_orders::backend;

    /// splitmix64: a well-mixed u64 from any u64.
    pub fn mix(mut x: u64) -> u64 {
        x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
        x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        x ^ (x >> 31)
    }

    /// A number for one decision about one request: the same seed and
    /// salt always give the same number, and different salts unrelated ones.
    pub fn pick(seed: u64, salt: &str) -> u64 {
        let fnv = salt.bytes().fold(0xcbf2_9ce4_8422_2325_u64, |h, b| (h ^ u64::from(b)).wrapping_mul(0x100_0000_01b3));
        mix(seed ^ fnv)
    }

    /// One line in 16 fails on purpose.
    pub fn line_fails(seed: u64, sku: &str) -> bool {
        pick(seed, &format!("fail {sku}")).is_multiple_of(16)
    }

    /// Whether a line is priced by the prices service (or on the pool).
    pub fn priced_remotely(seed: u64, sku: &str) -> bool {
        pick(seed, &format!("kind {sku}")).is_multiple_of(2)
    }

    /// The delivery speed.
    pub fn speed(seed: u64) -> &'static str {
        if pick(seed, "speed").is_multiple_of(2) { "standard" } else { "express" }
    }

    /// The notification channels, any of three, often none.
    pub fn channels(seed: u64) -> Vec<&'static str> {
        let bits = pick(seed, "channels");
        [("email", 1), ("sms", 2), ("push", 4)].into_iter().filter(|(_, b)| bits & b != 0).map(|(c, _)| c).collect()
    }

    /// What a channel's receipt says.
    pub fn receipt(channel: &str, seed: u64) -> String {
        format!("{channel} {seed:016x}")
    }

    /// How long a mirror takes to answer, in ms.
    pub fn mirror_delay_ms(seed: u64, mirror: &str) -> u64 {
        pick(seed, &format!("mirror {mirror}")) % 31
    }

    /// What every mirror answers.
    pub fn mirror_answer(seed: u64) -> u64 {
        seed % 997
    }

    /// Units in stock of a SKU.
    pub fn stock(seed: u64, sku: &str) -> u64 {
        pick(seed, &format!("stock {sku}")) % 50
    }

    /// The exchange rate in thousandths, or `None` when the `fx` plan fails
    /// on purpose (one request in 16).
    pub fn rate_milli(seed: u64) -> Option<u64> {
        let n = pick(seed, "fx");
        if n.is_multiple_of(16) { None } else { Some(900 + n % 200) }
    }

    /// One audit in 2048 runs past the deadline, to be cancelled there.
    pub fn audit_overruns(seed: u64) -> bool {
        pick(seed, "audit").is_multiple_of(2048)
    }

    /// Everything a request's paths must produce.
    #[derive(Debug, PartialEq, Eq)]
    pub struct Expected {
        /// Priced lines, in item order, without the failed ones.
        pub lines: Vec<u64>,
        /// Positions of the lines that failed on purpose.
        pub failed: Vec<u64>,
        /// Shipping cents and days.
        pub shipping: (u64, u32),
        /// The delivery estimate's words.
        pub arrives_in: String,
        /// The receipts, sorted; `None` when no channel was chosen.
        pub receipts: Option<Vec<String>>,
        /// The mirrors' answer.
        pub mirror_answer: u64,
        /// Units in stock, per item.
        pub stock: Vec<u64>,
        /// The rate in thousandths, and whether it fell back to 1.000.
        pub rate: (u64, bool),
        /// Lines plus shipping, at the rate.
        pub total_cents: u64,
    }

    /// The answer for an order, a postcode and a seed.
    pub fn expected(items: &[Item], postcode: &str, seed: u64) -> Expected {
        let mut lines = Vec::new();
        let mut failed = Vec::new();
        for (i, item) in items.iter().enumerate() {
            if line_fails(seed, &item.sku) {
                failed.push(i as u64);
            } else {
                lines.push(backend::price(&item.sku) * u64::from(item.qty));
            }
        }
        let shipping = backend::shipping(speed(seed), postcode);
        let arrives_in = if shipping.1 == 1 { "1 day".to_owned() } else { format!("{} days", shipping.1) };
        let mut receipts: Vec<String> = channels(seed).into_iter().map(|c| receipt(c, seed)).collect();
        receipts.sort();
        let rate = rate_milli(seed).map_or((1000, true), |r| (r, false));
        let total_cents = (lines.iter().sum::<u64>() + shipping.0) * rate.0 / 1000;
        Expected {
            lines,
            failed,
            shipping,
            arrives_in,
            receipts: (!receipts.is_empty()).then_some(receipts),
            mirror_answer: mirror_answer(seed),
            stock: items.iter().map(|i| stock(seed, &i.sku)).collect(),
            rate,
            total_cents,
        }
    }
}

/// What no metric shows, counted since the process started.
pub mod counters {
    use super::{AtomicU64, Ordering};

    macro_rules! counters {
        ($($name:ident: $doc:literal,)*) => {
            $( #[doc = $doc] pub static $name: AtomicU64 = AtomicU64::new(0); )*
            /// Every counter as a JSON object, by lowercase name.
            pub fn json() -> serde_json::Value {
                serde_json::json!({ $( stringify!($name).to_lowercase(): $name.load(Ordering::Relaxed), )* })
            }
        };
    }

    counters! {
        MIRRORS_STARTED: "Mirror paths started.",
        MIRRORS_FINISHED: "Mirror paths that ran to the end (the rest were cancelled by the partial join).",
        AUDITS_STARTED: "Detached audit paths started.",
        AUDITS_FINISHED: "Detached audit paths that ran to the end.",
        OVERRUNS_STARTED: "Audits that sleep past the request's deadline.",
        OVERRUNS_FINISHED: "Audits that slept past the deadline and still finished: must stay 0.",
        EMPTY_CHOICES: "Multibranches that chose no arm.",
        COLLECTED_FAILURES: "Lines that failed on purpose and were collected.",
        FX_FALLBACKS: "Requests whose `fx` plan failed on purpose.",
        CHECK_FAILURES: "Requests whose answer was wrong.",
        BATCHES: "Kafka batches summed.",
        BATCH_RECORDS: "Records in the Kafka batches summed.",
    }

    /// Add one.
    pub fn inc(counter: &AtomicU64) {
        counter.fetch_add(1, Ordering::Relaxed);
    }
}

use counters::inc;

/// Config naming a service.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServiceConfig {
    /// Service name in `services.toml`.
    pub service: String,
}

/// Config naming a thread pool.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PoolConfig {
    /// The `[pools.<name>]` to compute on.
    pub pool: String,
}

/// Config naming something: a channel, a mirror.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NameConfig {
    /// The name.
    pub name: String,
}

macro_rules! no_config {
    ($($t:ident),*) => {$(
        impl Build for $t {
            type Config = NoConfig;
            fn build(_: NoConfig) -> Result<Self, BuildError> {
                Ok(Self)
            }
        }
    )*};
}

fn json_reply(value: &impl Serialize) -> Result<Reply, NodeError> {
    Ok(Reply::ok(serde_json::to_vec(value)?)
        .with_header(http::header::CONTENT_TYPE, http::HeaderValue::from_static("application/json")))
}

// ---- full: decode -------------------------------------------------------

forkline::interface! {
    /// The order and the request's seed.
    pub struct FullDecodeIo {
        engraved items:    Vec<Item>,
        engraved postcode: String,
        engraved seed:     u64,
    }
}

#[derive(Deserialize)]
struct FullOrder {
    items: Vec<Item>,
    postcode: String,
    seed: Option<u64>,
}

/// Parses the order; the seed is the body's `seed`, or else comes from the
/// request id.
#[derive(Debug)]
pub struct FullDecoder;
no_config!(FullDecoder);

impl Decode for FullDecoder {
    type Io<'a> = FullDecodeIo<'a>;
    fn decode(&self, cx: &Ctx, body: &Bytes, mut io: FullDecodeIo<'_>) -> Result<(), NodeError> {
        let order: FullOrder =
            serde_json::from_slice(body).map_err(|e| NodeError::bad_request(format!("invalid order: {e}")))?;
        if order.items.is_empty() || order.items.iter().any(|i| !i.sku.chars().all(|c| c.is_ascii_alphanumeric())) {
            return Err(NodeError::bad_request("an order needs items whose `sku` is letters and digits"));
        }
        io.set_seed(order.seed.unwrap_or_else(|| model::mix(cx.request_id().0)));
        io.set_items(order.items);
        io.set_postcode(order.postcode);
        Ok(())
    }
}

// ---- price_line: one line, called by for_each -----------------------------

forkline::interface! {
    /// The branch reads the item and the seed.
    pub struct KindIo {
        read item: Item,
        read seed: u64,
    }
}

/// Prices a line remotely or on the pool, as the seed says.
#[derive(Debug)]
pub struct ByKind;
no_config!(ByKind);

impl Branch for ByKind {
    type Io<'a> = KindIo<'a>;
    fn choose(&self, _cx: &Ctx, io: KindIo<'_>) -> Result<&'static str, NodeError> {
        Ok(if model::priced_remotely(*io.seed(), &io.item().sku) { "catalogue" } else { "local" })
    }
}

forkline::interface! {
    /// One unit's price.
    pub struct UnitIo {
        read     item:       Item,
        engraved unit_cents: u64,
    }
}

/// `GET /prices/{sku}` on the prices service.
#[derive(Debug)]
pub struct Lookup {
    client: HttpClient,
}

impl Build for Lookup {
    type Config = ServiceConfig;
    fn build_with(config: ServiceConfig, cx: &BuildContext<'_>) -> Result<Self, BuildError> {
        Ok(Self { client: cx.service(&config.service)? })
    }
}

impl Module for Lookup {
    type Io<'a> = UnitIo<'a>;
    async fn call(&self, cx: &Ctx, mut io: UnitIo<'_>) -> Result<(), NodeError> {
        let sku = io.item().sku.clone();
        let text = self.client.get(cx, format!("/prices/{sku}")).await?.error_for_status()?.text()?;
        let cents = text
            .lines()
            .find_map(|line| line.strip_prefix(sku.as_str())?.trim().parse::<u64>().ok())
            .ok_or_else(|| NodeError::msg(format!("no price for `{sku}` in `{text}`")))?;
        io.set_unit_cents(cents);
        Ok(())
    }
}

/// Works the price out on a thread pool, after some CPU work.
#[derive(Debug)]
pub struct Compute {
    pool: Pool,
}

impl Build for Compute {
    type Config = PoolConfig;
    fn build_with(config: PoolConfig, cx: &BuildContext<'_>) -> Result<Self, BuildError> {
        Ok(Self { pool: cx.pool(&config.pool)? })
    }
}

impl Module for Compute {
    type Io<'a> = UnitIo<'a>;
    async fn call(&self, cx: &Ctx, mut io: UnitIo<'_>) -> Result<(), NodeError> {
        let sku = io.item().sku.clone();
        let cents = self
            .pool
            .run(cx, move || {
                // About 10 µs of work, kept by black_box.
                std::hint::black_box((0..2000u64).fold(0, |h, i| model::mix(h ^ i)));
                forkline_orders::backend::price(&sku)
            })
            .await?;
        io.set_unit_cents(cents);
        Ok(())
    }
}

forkline::interface! {
    /// A line: the unit price times the quantity.
    pub struct LineIo {
        read     item:       Item,
        read     seed:       u64,
        read     unit_cents: u64,
        engraved line_cents: u64,
    }
}

/// The line's price; fails on purpose for one line in 16.
#[derive(Debug)]
pub struct LinePrice;
no_config!(LinePrice);

impl Module for LinePrice {
    type Io<'a> = LineIo<'a>;
    async fn call(&self, _cx: &Ctx, mut io: LineIo<'_>) -> Result<(), NodeError> {
        let item = io.item();
        if model::line_fails(*io.seed(), &item.sku) {
            return Err(NodeError::bad_request(format!("planned failure for `{}`", item.sku)));
        }
        let cents = *io.unit_cents() * u64::from(item.qty);
        io.set_line_cents(cents);
        Ok(())
    }
}

// ---- price_cart: for_each over the lines, called by `cart` ---------------

forkline::interface! {
    /// The lines for_each could not price.
    pub struct TallyIo {
        read     unpriced: Vec<ElementFailure>,
        engraved failed:   Vec<u64>,
    }
}

/// Keeps the planned failures' positions; any other failure fails the node
/// with its own kind, so a timeout is not taken for a planned failure.
#[derive(Debug)]
pub struct Tally;
no_config!(Tally);

impl Module for Tally {
    type Io<'a> = TallyIo<'a>;
    async fn call(&self, _cx: &Ctx, mut io: TallyIo<'_>) -> Result<(), NodeError> {
        let mut failed = Vec::new();
        for f in io.unpriced() {
            if f.kind != ErrorKind::BadRequest {
                return Err(NodeError::new(f.kind, format!("line {}: {}", f.index, f.message)));
            }
            inc(&counters::COLLECTED_FAILURES);
            failed.push(f.index as u64);
        }
        io.set_failed(failed);
        Ok(())
    }
}

// ---- delivery --------------------------------------------------------------

forkline::interface! {
    /// The branch reads the seed.
    pub struct SeedIo {
        read seed: u64,
    }
}

/// Standard or express, as the seed says.
#[derive(Debug)]
pub struct BySpeed;
no_config!(BySpeed);

impl Branch for BySpeed {
    type Io<'a> = SeedIo<'a>;
    fn choose(&self, _cx: &Ctx, io: SeedIo<'_>) -> Result<&'static str, NodeError> {
        Ok(model::speed(*io.seed()))
    }
}

// ---- notify ----------------------------------------------------------------

/// Any of email, sms and push, as the seed says; often none.
#[derive(Debug)]
pub struct Channels;
no_config!(Channels);

impl MultiBranch for Channels {
    type Io<'a> = SeedIo<'a>;
    fn choose(&self, _cx: &Ctx, io: SeedIo<'_>) -> Result<Vec<&'static str>, NodeError> {
        let chosen = model::channels(*io.seed());
        if chosen.is_empty() {
            inc(&counters::EMPTY_CHOICES);
        }
        Ok(chosen)
    }
}

forkline::interface! {
    /// One channel's receipt; every channel writes `receipt`.
    pub struct NotifyIo {
        read      seed:    u64,
        tentative receipt: String,
    }
}

/// Writes the channel's receipt.
#[derive(Debug)]
pub struct Notify {
    channel: String,
}

impl Build for Notify {
    type Config = NameConfig;
    fn build(config: NameConfig) -> Result<Self, BuildError> {
        Ok(Self { channel: config.name })
    }
}

impl Module for Notify {
    type Io<'a> = NotifyIo<'a>;
    async fn call(&self, _cx: &Ctx, mut io: NotifyIo<'_>) -> Result<(), NodeError> {
        let receipt = model::receipt(&self.channel, *io.seed());
        io.set_receipt(receipt);
        Ok(())
    }
}

forkline::interface! {
    /// Folds each path's receipt into the list.
    pub struct ReceiptsIo {
        erased   receipt:  String,
        engraved receipts: Vec<String>,
    }
}

/// Collects the receipts, sorted.
#[derive(Debug)]
pub struct Receipts;
no_config!(Receipts);

impl Join for Receipts {
    type Io<'a> = ReceiptsIo<'a>;
    fn on_path(&self, _cx: &Ctx, path: &ReceiptsIo<'_>, mut merged: ReceiptsIo<'_>) -> Result<(), NodeError> {
        if let Some(all) = merged.receipts_or_default() {
            all.extend(path.receipt().cloned());
            all.sort();
        }
        merged.erase_receipt();
        Ok(())
    }
}

// ---- mirrors ---------------------------------------------------------------

/// Does nothing: a node to fork from.
#[derive(Debug)]
pub struct Pass;
no_config!(Pass);

impl Module for Pass {
    type Io<'a> = Empty<'a>;
    async fn call(&self, _cx: &Ctx, _io: Empty<'_>) -> Result<(), NodeError> {
        Ok(())
    }
}

forkline::interface! {
    /// A mirror's answer.
    pub struct MirrorIo {
        read      seed:         u64,
        tentative mirror_value: u64,
    }
}

/// Answers after a delay the seed sets, 0 to 30 ms.
#[derive(Debug)]
pub struct Mirror {
    name: String,
}

impl Build for Mirror {
    type Config = NameConfig;
    fn build(config: NameConfig) -> Result<Self, BuildError> {
        Ok(Self { name: config.name })
    }
}

impl Module for Mirror {
    type Io<'a> = MirrorIo<'a>;
    async fn call(&self, _cx: &Ctx, mut io: MirrorIo<'_>) -> Result<(), NodeError> {
        inc(&counters::MIRRORS_STARTED);
        let seed = *io.seed();
        tokio::time::sleep(Duration::from_millis(model::mirror_delay_ms(seed, &self.name))).await;
        io.set_mirror_value(model::mirror_answer(seed));
        inc(&counters::MIRRORS_FINISHED);
        Ok(())
    }
}

forkline::interface! {
    /// Takes the first mirror's answer.
    pub struct FirstIo {
        erased   mirror_value:  u64,
        engraved mirror_answer: u64,
    }
}

/// Continues on the first answer; the other mirrors are cancelled.
#[derive(Debug)]
pub struct FirstAnswer;
no_config!(FirstAnswer);

impl PartialJoin for FirstAnswer {
    type Io<'a> = FirstIo<'a>;
    fn on_path(&self, _cx: &Ctx, path: &FirstIo<'_>, mut merged: FirstIo<'_>) -> Result<JoinStep, NodeError> {
        let Some(value) = path.mirror_value().copied() else {
            return Ok(JoinStep::Wait);
        };
        merged.set_mirror_answer(value);
        merged.erase_mirror_value();
        Ok(JoinStep::Done)
    }
}

// ---- stock: over gRPC, to this server's own `Stock` method ------------------

forkline::interface! {
    /// Units in stock per item.
    pub struct StockIo {
        read     items: Vec<Item>,
        read     seed:  u64,
        engraved stock: Vec<u64>,
    }
}

#[derive(Serialize, Deserialize)]
struct StockRequest {
    skus: Vec<String>,
    seed: u64,
}

/// Asks the `Stock` gRPC method.
#[derive(Debug)]
pub struct StockViaGrpc {
    client: GrpcClient,
}

impl Build for StockViaGrpc {
    type Config = ServiceConfig;
    fn build_with(config: ServiceConfig, cx: &BuildContext<'_>) -> Result<Self, BuildError> {
        Ok(Self { client: cx.service(&config.service)? })
    }
}

impl Module for StockViaGrpc {
    type Io<'a> = StockIo<'a>;
    async fn call(&self, cx: &Ctx, mut io: StockIo<'_>) -> Result<(), NodeError> {
        let request = StockRequest { skus: io.items().iter().map(|i| i.sku.clone()).collect(), seed: *io.seed() };
        let reply = self.client.call(cx, "/forkline.v1.Plans/Stock", serde_json::to_vec(&request)?).await?;
        let stock: Vec<u64> = serde_json::from_slice(&reply)?;
        io.set_stock(stock);
        Ok(())
    }
}

forkline::interface! {
    /// The `stock` plan's request.
    pub struct StockDecodeIo {
        engraved skus: Vec<String>,
        engraved seed: u64,
    }
}

/// Parses a stock request.
#[derive(Debug)]
pub struct StockDecoder;
no_config!(StockDecoder);

impl Decode for StockDecoder {
    type Io<'a> = StockDecodeIo<'a>;
    fn decode(&self, _cx: &Ctx, body: &Bytes, mut io: StockDecodeIo<'_>) -> Result<(), NodeError> {
        let request: StockRequest =
            serde_json::from_slice(body).map_err(|e| NodeError::bad_request(format!("invalid stock request: {e}")))?;
        io.set_skus(request.skus);
        io.set_seed(request.seed);
        Ok(())
    }
}

forkline::interface! {
    /// Counts each SKU.
    pub struct CountIo {
        read     skus:   Vec<String>,
        read     seed:   u64,
        engraved counts: Vec<u64>,
    }
}

/// Units in stock of each SKU.
#[derive(Debug)]
pub struct StockCount;
no_config!(StockCount);

impl Module for StockCount {
    type Io<'a> = CountIo<'a>;
    async fn call(&self, _cx: &Ctx, mut io: CountIo<'_>) -> Result<(), NodeError> {
        let seed = *io.seed();
        let counts = io.skus().iter().map(|s| model::stock(seed, s)).collect();
        io.set_counts(counts);
        Ok(())
    }
}

forkline::interface! {
    /// The counts, to encode.
    pub struct CountsIo {
        read counts: Vec<u64>,
    }
}

/// The counts as a JSON list.
#[derive(Debug)]
pub struct StockEncoder;
no_config!(StockEncoder);

impl Encode for StockEncoder {
    type Io<'a> = CountsIo<'a>;
    fn encode(&self, _cx: &Ctx, io: CountsIo<'_>) -> Result<Reply, NodeError> {
        Ok(Reply::ok(serde_json::to_vec(io.counts())?))
    }
}

// ---- fx: a plan chosen at run time ------------------------------------------

forkline::interface! {
    /// The exchange rate, and whether it fell back.
    pub struct RateIo {
        read     seed:        u64,
        engraved rate_milli:  u64,
        engraved fx_fallback: bool,
    }
}

/// Runs the `fx` plan with `execute_plan`. A `bad_request` reply is its
/// planned failure, and the rate falls back to 1.000; any other failure
/// fails this node with the same kind.
#[derive(Debug)]
pub struct RateViaPlan;
no_config!(RateViaPlan);

impl Module for RateViaPlan {
    type Io<'a> = RateIo<'a>;
    async fn call(&self, cx: &Ctx, mut io: RateIo<'_>) -> Result<(), NodeError> {
        let reply = cx.execute_plan("fx", io.seed().to_string()).await?;
        let (rate, fallback) = match reply.status {
            Status::Ok => (std::str::from_utf8(&reply.body)?.parse::<u64>()?, false),
            Status::Error(ErrorKind::BadRequest) => {
                inc(&counters::FX_FALLBACKS);
                (1000, true)
            }
            Status::Error(kind) => {
                return Err(NodeError::new(kind, format!("`fx`: {}", String::from_utf8_lossy(&reply.body))));
            }
        };
        io.set_rate_milli(rate);
        io.set_fx_fallback(fallback);
        Ok(())
    }
}

forkline::interface! {
    /// The `fx` plan's seed.
    pub struct FxDecodeIo {
        engraved seed: u64,
    }
}

/// The body is the seed, as text.
#[derive(Debug)]
pub struct FxDecoder;
no_config!(FxDecoder);

impl Decode for FxDecoder {
    type Io<'a> = FxDecodeIo<'a>;
    fn decode(&self, _cx: &Ctx, body: &Bytes, mut io: FxDecodeIo<'_>) -> Result<(), NodeError> {
        let seed = std::str::from_utf8(body)
            .ok()
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| NodeError::bad_request("the body must be a seed"))?;
        io.set_seed(seed);
        Ok(())
    }
}

forkline::interface! {
    /// The rate in thousandths.
    pub struct FxRateIo {
        read     seed: u64,
        engraved rate: u64,
    }
}

/// The rate; fails on purpose for one request in 16.
#[derive(Debug)]
pub struct FxRate;
no_config!(FxRate);

impl Module for FxRate {
    type Io<'a> = FxRateIo<'a>;
    async fn call(&self, _cx: &Ctx, mut io: FxRateIo<'_>) -> Result<(), NodeError> {
        let rate = model::rate_milli(*io.seed()).ok_or_else(|| NodeError::bad_request("planned: no rate today"))?;
        io.set_rate(rate);
        Ok(())
    }
}

forkline::interface! {
    /// The rate, to encode.
    pub struct FxTextIo {
        read rate: u64,
    }
}

/// The rate as text.
#[derive(Debug)]
pub struct FxText;
no_config!(FxText);

impl Encode for FxText {
    type Io<'a> = FxTextIo<'a>;
    fn encode(&self, _cx: &Ctx, io: FxTextIo<'_>) -> Result<Reply, NodeError> {
        Ok(Reply::ok(io.rate().to_string()))
    }
}

// ---- audit: detached ---------------------------------------------------------

/// Runs on after the reply for 1 to 3 ms; one in 2048 runs past the
/// deadline, where it must be cancelled.
#[derive(Debug)]
pub struct Audit;
no_config!(Audit);

impl Module for Audit {
    type Io<'a> = SeedIo<'a>;
    async fn call(&self, cx: &Ctx, io: SeedIo<'_>) -> Result<(), NodeError> {
        let seed = *io.seed();
        inc(&counters::AUDITS_STARTED);
        if model::audit_overruns(seed) {
            inc(&counters::OVERRUNS_STARTED);
            tokio::time::sleep(cx.remaining() + Duration::from_millis(100)).await;
            inc(&counters::OVERRUNS_FINISHED);
        } else {
            tokio::time::sleep(Duration::from_millis(1 + seed % 3)).await;
        }
        inc(&counters::AUDITS_FINISHED);
        Ok(())
    }
}

// ---- collect, check, encode ----------------------------------------------------

/// Merges the paths; each brings its own keys.
#[derive(Debug)]
pub struct Rejoin;
no_config!(Rejoin);

impl Join for Rejoin {
    type Io<'a> = Empty<'a>;
    fn on_path(&self, _cx: &Ctx, _path: &Empty<'_>, _merged: Empty<'_>) -> Result<(), NodeError> {
        Ok(())
    }
}

forkline::interface! {
    /// Everything the paths produced.
    pub struct CheckIo {
        read     items:         Vec<Item>,
        read     postcode:      String,
        read     seed:          u64,
        read     lines:         Vec<u64>,
        read     failed:        Vec<u64>,
        read     shipping_cents: u64,
        read     days:          u32,
        read     arrives_in:    String,
        read     receipts:      Option<Vec<String>>,
        read     mirror_answer: u64,
        read     stock:         Vec<u64>,
        read     rate_milli:    u64,
        read     fx_fallback:   bool,
        engraved total_cents:   u64,
    }
}

/// Compares every path's result with [`model::expected`], and fails the
/// request with `soak check failed` on the first difference.
#[derive(Debug)]
pub struct Check;
no_config!(Check);

impl Module for Check {
    type Io<'a> = CheckIo<'a>;
    async fn call(&self, _cx: &Ctx, mut io: CheckIo<'_>) -> Result<(), NodeError> {
        let want = model::expected(io.items(), io.postcode(), *io.seed());
        let got = model::Expected {
            lines: io.lines().clone(),
            failed: io.failed().clone(),
            shipping: (*io.shipping_cents(), *io.days()),
            arrives_in: io.arrives_in().clone(),
            receipts: io.receipts().cloned(),
            mirror_answer: *io.mirror_answer(),
            stock: io.stock().clone(),
            rate: (*io.rate_milli(), *io.fx_fallback()),
            total_cents: (io.lines().iter().sum::<u64>() + *io.shipping_cents()) * *io.rate_milli() / 1000,
        };
        if got != want {
            inc(&counters::CHECK_FAILURES);
            return Err(NodeError::internal(format!(
                "soak check failed for seed {}: got {got:?}, want {want:?}",
                io.seed()
            )));
        }
        io.set_total_cents(want.total_cents);
        Ok(())
    }
}

forkline::interface! {
    /// What the reply shows.
    pub struct FullReplyIo {
        read seed:        u64,
        read total_cents: u64,
        read lines:       Vec<u64>,
        read failed:      Vec<u64>,
        read receipts:    Option<Vec<String>>,
        read fx_fallback: bool,
    }
}

#[derive(Serialize)]
struct FullReply<'a> {
    seed: u64,
    total_cents: u64,
    lines: &'a [u64],
    failed: &'a [u64],
    receipts: &'a [String],
    fx_fallback: bool,
}

/// The checked answer as JSON.
#[derive(Debug)]
pub struct FullEncoder;
no_config!(FullEncoder);

impl Encode for FullEncoder {
    type Io<'a> = FullReplyIo<'a>;
    fn encode(&self, _cx: &Ctx, io: FullReplyIo<'_>) -> Result<Reply, NodeError> {
        json_reply(&FullReply {
            seed: *io.seed(),
            total_cents: *io.total_cents(),
            lines: io.lines(),
            failed: io.failed(),
            receipts: io.receipts().map_or(&[][..], Vec::as_slice),
            fx_fallback: *io.fx_fallback(),
        })
    }
}

// ---- Kafka batch mode: full_batch and record_total ----------------------------------

forkline::interface! {
    /// The order a record carries, and its seed.
    pub struct ParseRecordIo {
        read     record:   forkline_kafka::KafkaRecord,
        engraved items:    Vec<Item>,
        engraved postcode: String,
        engraved seed:     u64,
    }
}

/// Reads the order in a record's value; the seed comes from the record's
/// partition and offset, so a retried batch gets the same answers.
#[derive(Debug)]
pub struct ParseRecord;
no_config!(ParseRecord);

impl Module for ParseRecord {
    type Io<'a> = ParseRecordIo<'a>;
    async fn call(&self, _cx: &Ctx, mut io: ParseRecordIo<'_>) -> Result<(), NodeError> {
        let record = io.record();
        let seed = model::mix((u64::from(record.partition.unsigned_abs()) << 48) ^ record.offset.unsigned_abs());
        let order: FullOrder = serde_json::from_slice(record.value.as_deref().unwrap_or_default())
            .map_err(|e| NodeError::bad_request(format!("invalid order: {e}")))?;
        io.set_items(order.items);
        io.set_postcode(order.postcode);
        io.set_seed(seed);
        Ok(())
    }
}

forkline::interface! {
    /// A record's priced lines, to check and sum.
    pub struct RecordCheckIo {
        read     items:        Vec<Item>,
        read     postcode:     String,
        read     seed:         u64,
        read     lines:        Vec<u64>,
        read     failed:       Vec<u64>,
        engraved record_cents: u64,
    }
}

/// Checks a record's lines against [`model::expected`] and sums them.
#[derive(Debug)]
pub struct RecordCheck;
no_config!(RecordCheck);

impl Module for RecordCheck {
    type Io<'a> = RecordCheckIo<'a>;
    async fn call(&self, _cx: &Ctx, mut io: RecordCheckIo<'_>) -> Result<(), NodeError> {
        let want = model::expected(io.items(), io.postcode(), *io.seed());
        if (io.lines(), io.failed()) != (&want.lines, &want.failed) {
            inc(&counters::CHECK_FAILURES);
            return Err(NodeError::internal(format!(
                "soak check failed for seed {}: lines {:?} failed {:?}, want {:?} {:?}",
                io.seed(),
                io.lines(),
                io.failed(),
                want.lines,
                want.failed
            )));
        }
        let cents = io.lines().iter().sum();
        io.set_record_cents(cents);
        Ok(())
    }
}

forkline::interface! {
    /// A batch's totals, to sum and publish.
    pub struct SumBatchIo {
        read     records: Vec<forkline_kafka::KafkaRecord>,
        read     totals:  Vec<u64>,
        read     bad:     Vec<ElementFailure>,
        engraved value:   Bytes,
    }
}

/// Sums the batch, one total per record, into the value to publish. A record
/// that failed fails the batch with that record's kind, so it is retried.
#[derive(Debug)]
pub struct SumBatch;
no_config!(SumBatch);

impl Module for SumBatch {
    type Io<'a> = SumBatchIo<'a>;
    async fn call(&self, _cx: &Ctx, mut io: SumBatchIo<'_>) -> Result<(), NodeError> {
        if let Some(f) = io.bad().first() {
            return Err(NodeError::new(f.kind, format!("record {}: {}", f.index, f.message)));
        }
        let (n, totals) = (io.records().len(), io.totals());
        if totals.len() != n {
            inc(&counters::CHECK_FAILURES);
            return Err(NodeError::internal(format!("soak check failed: {} totals for {n} records", totals.len())));
        }
        let summary = serde_json::json!({ "records": n, "cents": totals.iter().sum::<u64>() });
        inc(&counters::BATCHES);
        counters::BATCH_RECORDS.fetch_add(n as u64, Ordering::Relaxed);
        io.set_value(Bytes::from(serde_json::to_vec(&summary)?));
        Ok(())
    }
}

// ---- stats -----------------------------------------------------------------------

/// Ignores the body.
#[derive(Debug)]
pub struct Ignore;
no_config!(Ignore);

impl Decode for Ignore {
    type Io<'a> = Empty<'a>;
    fn decode(&self, _cx: &Ctx, _body: &Bytes, _io: Empty<'_>) -> Result<(), NodeError> {
        Ok(())
    }
}

/// The [`counters`] as JSON.
#[derive(Debug)]
pub struct StatsEncoder;
no_config!(StatsEncoder);

impl Encode for StatsEncoder {
    type Io<'a> = Empty<'a>;
    fn encode(&self, _cx: &Ctx, _io: Empty<'_>) -> Result<Reply, NodeError> {
        json_reply(&counters::json())
    }
}

/// Every module the soak plans use, the orders example's included.
pub fn registry() -> Result<Registry, RegistryError> {
    use forkline_orders as orders;
    Registry::builder()
        // quote, as in the orders example
        .decode::<orders::OrderDecoder>("OrderDecoder")
        .module::<orders::Pricing>("Pricing")
        .branch::<orders::ByDelivery>("ByDelivery")
        .module::<orders::Shipping>("Shipping")
        .module::<orders::Eta>("Eta")
        .join::<orders::Total>("Total")
        .encode::<orders::QuoteEncoder>("QuoteEncoder")
        .terminal::<orders::ErrorEncoder>("ErrorEncoder")
        // full and the plans it calls
        .decode::<FullDecoder>("FullDecoder")
        .branch::<ByKind>("ByKind")
        .module::<Lookup>("Lookup")
        .module::<Compute>("Compute")
        .module::<LinePrice>("LinePrice")
        .module::<Tally>("Tally")
        .branch::<BySpeed>("BySpeed")
        .multi_branch::<Channels>("Channels")
        .module::<Notify>("Notify")
        .join::<Receipts>("Receipts")
        .module::<Pass>("Pass")
        .module::<Mirror>("Mirror")
        .partial_join::<FirstAnswer>("FirstAnswer")
        .module::<StockViaGrpc>("StockViaGrpc")
        .decode::<StockDecoder>("StockDecoder")
        .module::<StockCount>("StockCount")
        .encode::<StockEncoder>("StockEncoder")
        .module::<RateViaPlan>("RateViaPlan")
        .decode::<FxDecoder>("FxDecoder")
        .module::<FxRate>("FxRate")
        .encode::<FxText>("FxText")
        .module::<Audit>("Audit")
        .join::<Rejoin>("Rejoin")
        .module::<Check>("Check")
        .encode::<FullEncoder>("FullEncoder")
        .module::<ParseRecord>("ParseRecord")
        .module::<RecordCheck>("RecordCheck")
        .module::<SumBatch>("SumBatch")
        .module::<forkline_kafka::Publish>("Publish")
        .decode::<Ignore>("Ignore")
        .encode::<StatsEncoder>("StatsEncoder")
        .build()
}
