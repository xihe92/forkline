//! Kafka for Forkline.
//!
//! - A **source**, `[[kafka]]` in `server.toml`: one member of a consumer
//!   group that runs a plan per record, like an HTTP listener runs one per
//!   request. One Tokio task per assigned partition keeps a partition's
//!   records in order; offsets are committed after the plan succeeded, so
//!   delivery is at least once.
//! - A **producer** service kind, `kind = "kafka"` in `services.toml`, and a
//!   [`Publish`] module that sends to a topic, and an [`Ack`] encode module
//!   for plans whose reply nobody reads.
//! - **Batch mode**: a route with `batch` runs a called plan once per batch
//!   of records, its input `records` a `Vec<`[`KafkaRecord`]`>`.
//!
//! ```ignore
//! forkline_server::cli::App::new(registry)
//!     .service_kinds(ServiceKinds::default().register("kafka", forkline_kafka::producer))
//!     .source(forkline_kafka::source())
//!     .run()
//! ```

#![forbid(unsafe_code)]

mod batch;
mod config;
mod lane;
pub mod metrics;
mod offsets;
mod producer;
mod source;

pub use batch::KafkaRecord;
pub use config::{Batch, KafkaSourceConfig, Ordering, Retry};
pub use producer::{Ack, Delivered, KafkaProducer, ProducerSettings, Publish, PublishConfig, PublishIo, producer};
pub use source::{KafkaSource, source};
