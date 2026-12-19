//! The Kafka chapter's samples.

use std::process::ExitCode;

use bytes::Bytes;
use forkline::{Build, BuildError, Ctx, Module, NoConfig, NodeError, Registry};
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

/// The modules the Kafka samples use, besides the book's others.
pub fn registry() -> Result<Registry, forkline::RegistryError> {
    Registry::builder()
        .decode::<crate::OrderDecoder>("OrderDecoder")
        .module::<MakeReceipt>("MakeReceipt")
        .module::<forkline_kafka::Publish>("Publish")
        .encode::<forkline_kafka::Ack>("Ack")
        .terminal::<crate::JsonError>("JsonError")
        .build()
}
