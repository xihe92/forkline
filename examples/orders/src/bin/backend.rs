//! A fake backend for local runs of the orders example, on 127.0.0.1:9001:
//! `/prices/{sku,sku,...}` answers one `sku cents` line per item, and
//! `/shipping/{speed}/{postcode}` answers `cents days`.

#![forbid(unsafe_code)]

use std::process::ExitCode;

use axum::Router;
use axum::extract::Path;
use axum::routing::get;

/// A made-up but stable price for a SKU.
fn price(sku: &str) -> u64 {
    sku.bytes().map(u64::from).sum::<u64>() % 900 + 100
}

async fn prices(Path(skus): Path<String>) -> String {
    skus.split(',').map(|sku| format!("{sku} {}\n", price(sku))).collect()
}

async fn shipping(Path((speed, postcode)): Path<(String, String)>) -> String {
    let zone = postcode.bytes().next().map_or(0, |b| u64::from(b.saturating_sub(b'0')));
    match speed.as_str() {
        "express" => format!("{} 1", 1200 + 50 * zone),
        _ => format!("{} 3", 450 + 20 * zone),
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let app = Router::new().route("/prices/{skus}", get(prices)).route("/shipping/{speed}/{postcode}", get(shipping));
    let listener = match tokio::net::TcpListener::bind("127.0.0.1:9001").await {
        Ok(l) => l,
        Err(e) => {
            eprintln!("error: cannot bind 127.0.0.1:9001: {e}");
            return ExitCode::FAILURE;
        }
    };
    println!("backend on http://127.0.0.1:9001");
    match axum::serve(listener, app).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}
