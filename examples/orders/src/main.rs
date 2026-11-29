//! ```sh
//! cargo run -p forkline-orders --bin orders-backend &
//! cargo run -p forkline-orders -- serve --config examples/orders/server.toml \
//!     --plans examples/orders/plans.toml --services examples/orders/services.toml
//! curl -d '{"items":[{"sku":"tea","qty":2}],"delivery":"express","postcode":"10115"}' http://127.0.0.1:8080/quote
//! ```

#![forbid(unsafe_code)]

use std::process::ExitCode;

fn main() -> ExitCode {
    match forkline_orders::registry() {
        Ok(registry) => forkline_server::cli::main_with(registry),
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}
