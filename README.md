# Forkline

Forkline is a Rust plan engine for backend services. You write small modules,
declare which named values of a request each one reads and writes, and wire
them into a graph in a TOML plan. Forkline runs that graph for every request,
over HTTP, gRPC or TCP, with the same deadlines, error handling, metrics and tracing on
every step.

Transport, concurrency and telemetry come from existing crates (Tokio, tower,
hyper, axum, tonic, tracing). Forkline adds what they don't: config-defined
pipelines, typed data contracts checked at load time, fork/join with merge
rules, and plan reloads that never mix two configurations inside one request.

```toml
[plans.quote]
root = "decode"
terminal = "error"
time_budget_ms = 100
links = [
  "decode -> route",
  "route -> standard : standard", "route -> express : express",
  "standard -> merge", "express -> merge",
  "merge -> encode",
]
```

## Documentation

- [Reference manual](https://xihe92.github.io/forkline/), modelled on the
  Spring WebFlux reference: concepts, every config key, metric and error
  kind, and a page for readers coming from Spring. Its source is in
  [`docs/`](docs/src/introduction.md), and its code samples are compiled and
  tested (`docs/snippets`).
- [API docs](https://xihe92.github.io/forkline/api/forkline/) for the
  `forkline*` crates.

## Features

- Plans with forks, branches, multibranches, joins, merge rules and subplans
- Contracts (`interface!`) checked when a plan loads: types, keys a node needs
  engraved upstream on every path, and engraved keys written only once
- Deadlines, cancellation, panic isolation, detached paths
- HTTP (HTTP/1.1 and h2c), gRPC (raw bytes, no generated code) and
  length-delimited TCP listeners
- Services from `services.toml`: HTTP and gRPC clients with per-attempt
  timeouts, a retry budget, concurrency limits and a circuit breaker
- Hot reload (admin API, `SIGHUP`, file watcher) with rollback
- Admission control, stale-request shedding, graceful drain
- Named thread pools for blocking work, and a detector for modules that block
- Prometheus metrics, JSON logs, OTLP traces, optional jemalloc statistics
- A test kit for modules, and plan checks that run from `cargo test`

Status: release candidate 1.0.0-rc.3; see [CHANGELOG.md](CHANGELOG.md).

## Using it

Forkline is on [crates.io](https://crates.io/crates/forkline):

```toml
[dependencies]
forkline = "1.0.0-rc.3"
forkline-server = "1.0.0-rc.3"
```

[Building your server](https://xihe92.github.io/forkline/server/building.html)
lists the other crates and shows the `main` function.

## Quick start

```sh
cargo run -p forkline-echo -- serve \
  --config examples/echo/server.toml --plans examples/echo/plans.toml

curl -d 'hi' http://127.0.0.1:8080/echo
# echo: hi
```

The [Quick start](docs/src/quick-start.md) continues with a live plan change
and the orders example, an order quote service that forks, branches and joins
over two backend calls.

## Requirements

Rust 1.88 or newer. Supported on Linux; builds and runs on macOS for
development.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for the crate layout, the checks CI
runs, and how to build the book.

## Licence

Licensed under either of

* Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or
  <https://www.apache.org/licenses/LICENSE-2.0>)
* MIT licence ([LICENSE-MIT](LICENSE-MIT) or <https://opensource.org/licenses/MIT>)

at your option.

Unless you explicitly state otherwise, any contribution intentionally
submitted for inclusion in the work by you, as defined in the Apache-2.0
licence, shall be dual licensed as above, without any additional terms or
conditions.
