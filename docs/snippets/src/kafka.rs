//! The Kafka chapter's samples.

use std::collections::BTreeMap;
use std::process::ExitCode;

use bytes::Bytes;
use forkline::{Build, BuildError, Ctx, ElementFailure, Module, NoConfig, NodeError, Registry};
use forkline_kafka::KafkaRecord;
use forkline_services::ServiceKinds;
use serde::Serialize;

use crate::Order;

// ANCHOR: main
/// A server that consumes orders from Kafka and publishes receipts.
pub fn main_with_kafka(registry: Registry) -> ExitCode {
    forkline_server::cli::App::new(registry)
        .service_kinds(ServiceKinds::default().register("kafka", forkline_kafka::producer))
        .source(forkline_kafka::source())
        .run()
}
// ANCHOR_END: main

// ANCHOR: receipt
forkline::interface! {
    /// Turns the order into the receipt to publish, keyed by the order id.
    pub struct ReceiptIo {
        read order:     Order,
        engraved key:   Bytes,
        engraved value: Bytes,
    }
}

#[derive(Serialize)]
struct Receipt<'a> {
    order: &'a str,
    subtotal_cents: u64,
    /// Where the order came from: `orders/3@1234`.
    from: Option<String>,
}

/// The receipt for an order, as JSON.
#[derive(Debug)]
pub struct MakeReceipt;

impl Build for MakeReceipt {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}

impl Module for MakeReceipt {
    type Io<'a> = ReceiptIo<'a>;
    async fn call(&self, cx: &Ctx, mut io: ReceiptIo<'_>) -> Result<(), NodeError> {
        // The record the order came from: topic, partition, offset, key, headers.
        let from = cx.env().kafka.as_ref().map(|r| format!("{}/{}@{}", r.topic, r.partition, r.offset));
        let order = io.order();
        let receipt = Receipt { order: &order.id, subtotal_cents: order.subtotal_cents(), from };
        let receipt = serde_json::to_vec(&receipt)?;
        io.set_key(Bytes::from(order.id.clone()));
        io.set_value(Bytes::from(receipt));
        Ok(())
    }
}
// ANCHOR_END: receipt

// ANCHOR: batch
forkline::interface! {
    /// One click record's ad: what `parse_click` runs per record.
    pub struct ClickIo {
        read record: KafkaRecord,
        engraved ad: String,
    }
}

/// The ad a click record names: its value, as text.
#[derive(Debug)]
pub struct ParseClick;

impl Build for ParseClick {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}

impl Module for ParseClick {
    type Io<'a> = ClickIo<'a>;
    async fn call(&self, _cx: &Ctx, mut io: ClickIo<'_>) -> Result<(), NodeError> {
        let value = io.record().value.clone().unwrap_or_default();
        let ad = std::str::from_utf8(&value).map_err(|e| NodeError::bad_request(e.to_string()))?;
        if ad.is_empty() {
            return Err(NodeError::bad_request("a click names no ad"));
        }
        io.set_ad(ad.to_owned());
        Ok(())
    }
}

forkline::interface! {
    /// The batch's ads, in record order, and the records that named none.
    pub struct CountIo {
        read ads:        Vec<String>,
        read unreadable: Vec<ElementFailure>,
        engraved counts: BTreeMap<String, u64>,
    }
}

/// Clicks per ad in the batch: one increment per ad, in one write, instead
/// of one write per click.
#[derive(Debug)]
pub struct CountClicks;

impl Build for CountClicks {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}

impl Module for CountClicks {
    type Io<'a> = CountIo<'a>;
    async fn call(&self, _cx: &Ctx, mut io: CountIo<'_>) -> Result<(), NodeError> {
        let mut counts = BTreeMap::new();
        for ad in io.ads() {
            *counts.entry(ad.clone()).or_insert(0u64) += 1;
        }
        // Here a real module runs one transaction:
        //   UPDATE ads SET clicks = clicks + $n WHERE id = $ad   -- once per ad
        // and records the unreadable clicks somewhere to look at.
        let _ = io.unreadable();
        io.set_counts(counts);
        Ok(())
    }
}
// ANCHOR_END: batch

/// The modules the Kafka samples use, besides the book's others.
pub fn registry() -> Result<Registry, forkline::RegistryError> {
    Registry::builder()
        .decode::<crate::OrderDecoder>("OrderDecoder")
        .module::<MakeReceipt>("MakeReceipt")
        .module::<forkline_kafka::Publish>("Publish")
        .module::<ParseClick>("ParseClick")
        .module::<CountClicks>("CountClicks")
        .encode::<forkline_kafka::Ack>("Ack")
        .terminal::<crate::JsonError>("JsonError")
        .build()
}
