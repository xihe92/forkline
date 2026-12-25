//! A fake backend for local runs of the orders example, on 127.0.0.1:9001:
//! `/prices/{sku,sku,...}` answers one `sku cents` line per item, and
//! `/shipping/{speed}/{postcode}` answers `cents days`.

#![forbid(unsafe_code)]

use std::process::ExitCode;

#[tokio::main]
async fn main() -> ExitCode {
    let listener = match tokio::net::TcpListener::bind("127.0.0.1:9001").await {
        Ok(l) => l,
        Err(e) => {
            eprintln!("error: cannot bind 127.0.0.1:9001: {e}");
            return ExitCode::FAILURE;
        }
    };
    println!("backend on http://127.0.0.1:9001");
    match axum::serve(listener, forkline_orders::backend::router()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}
