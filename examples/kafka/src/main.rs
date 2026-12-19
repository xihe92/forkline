//! Consumes `soak-in` and publishes every record on to `soak-out`.
//!
//! ```sh
//! forkline-kafka-example serve --config server.toml --plans examples/kafka/plans.toml \
//!     --services examples/kafka/services.toml
//! ```

use std::process::ExitCode;

use bytes::Bytes;
use forkline::{Build, BuildError, Ctx, Decode, Empty, NoConfig, NodeError, PlanError, Registry, Reply, Terminal};
use forkline_services::ServiceKinds;

forkline::interface! {
    /// The record's value, to publish on.
    pub struct ValueIo { engraved value: Bytes }
}

/// Keeps the body as `value`.
#[derive(Debug)]
pub struct Value;

impl Build for Value {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}

impl Decode for Value {
    type Io<'a> = ValueIo<'a>;
    fn decode(&self, _: &Ctx, body: &Bytes, mut io: ValueIo<'_>) -> Result<(), NodeError> {
        io.set_value(body.clone());
        Ok(())
    }
}

/// Answers a failure with its kind and message.
#[derive(Debug)]
pub struct Failed;

impl Build for Failed {
    type Config = NoConfig;
    fn build(_: NoConfig) -> Result<Self, BuildError> {
        Ok(Self)
    }
}

impl Terminal for Failed {
    type Io<'a> = Empty<'a>;
    fn respond(&self, _: &Ctx, _: Empty<'_>, error: &PlanError) -> Result<Reply, NodeError> {
        Ok(Reply::error(error.kind, error.message.clone()))
    }
}

fn main() -> ExitCode {
    let registry = match Registry::builder()
        .decode::<Value>("Value")
        .module::<forkline_kafka::Publish>("Publish")
        .encode::<forkline_kafka::Ack>("Ack")
        .terminal::<Failed>("Failed")
        .build()
    {
        Ok(r) => r,
        Err(e) => {
            eprintln!("error: {e}");
            return ExitCode::FAILURE;
        }
    };
    forkline_server::cli::App::new(registry)
        .service_kinds(ServiceKinds::default().register("kafka", forkline_kafka::producer))
        .source(forkline_kafka::source())
        .run()
}
