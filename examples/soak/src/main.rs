//! The soak server: `quote` and `full` over HTTP, `Stock` over gRPC, and
//! Kafka sources when `server.toml` has `[[kafka]]` sections.
//!
//! ```sh
//! cargo run -p forkline-orders --bin orders-backend &
//! cargo run -p forkline-soak -- serve --config examples/soak/server.toml \
//!     --plans examples/soak/plans.toml --services examples/soak/services.toml
//! curl -d '{"items":[{"sku":"tea","qty":2}],"postcode":"10115"}' http://127.0.0.1:8080/full
//! ```

#![forbid(unsafe_code)]

use std::process::ExitCode;

use forkline_services::ServiceKinds;

fn main() -> ExitCode {
    match forkline_soak::registry() {
        Ok(registry) => forkline_server::cli::App::new(registry)
            .service_kinds(ServiceKinds::default().register("kafka", forkline_kafka::producer))
            .source(forkline_kafka::source())
            .run(),
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}
