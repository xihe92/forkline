# Changelog

## 1.0.0-rc.3 (2026-12-25)

### Kafka: a source that runs a plan per record, and a producer

The new `forkline-kafka` crate adds a source, `[[kafka]]` in `server.toml`:
one consumer-group member (or `consumers` of them) that runs a plan per record, as a listener runs
one per request.

- One Tokio task per assigned partition, fed by the partition's own
  librdkafka queue. `ordering` is `partition` (one record at a time,
  default), `key` (one per key, keys in parallel) or `none`.
- `consumers = N` runs N group members for a section in one process, for
  when fetching is the limit (one by default); a group may have one section
  only.
- Offsets are committed after the plan succeeded, the lowest unfinished
  offset per partition, every `commit_interval_ms` and before a partition
  moves: delivery is at least once. Records carry their topic, partition,
  offset, key, headers and timestamp in `cx.env().kafka`.
- A partition is paused at `max_in_flight` records not finished. Failed runs
  are retried with exponential backoff (`retry`); after the last attempt a
  record goes to `dead_letter` with `forkline-error-*` headers, or the
  partition stops, and `/readyz` and `/admin/sources` say so.
  `/admin/sources` shows each partition's state, committed offset, records
  in flight, lag and bytes fetched ahead.
- Cooperative-sticky rebalances; a revoked partition drains and commits
  before it moves. Shutdown pauses, drains, commits and leaves the group.
- A `kafka` service kind (several producers, per-key order), a `Publish`
  module that waits for the broker's acknowledgement, and an `Ack` encode
  module.
- Batch mode: with `batch = { max_records, max_wait_ms }`, a route runs a
  called plan once per batch, its one input `records` a
  `Vec<KafkaRecord>`; a failed batch is retried whole, then dead-lettered
  record by record or the partition stops. A `for_each` with
  `on_error = "collect"` handles records one by one before aggregating.
- `forkline_kafka_*` metrics, and `GET /admin/sources`.
- Tests against a broker in CI, and `scripts/soak-kafka.sh`, nightly for 30
  minutes.
- The book has a Kafka chapter, with a Spring Cloud Stream table.

`forkline-server` gains sources: `App::source`, `Hooks::sources`, and the
`Source` and `RunningSource` traits, for anything besides listeners that
feeds a server requests. A server may then have no listener.

`Engine::call_with_env` runs a called plan with a given request environment.

**Breaking:** `RequestEnv` is `#[non_exhaustive]`, with a `kafka` field;
build one with `RequestEnv::new(protocol, received_at)` and set its fields.
`Protocol` has a `Kafka` variant. `Hooks` has a `sources` field (use
`..Hooks::default()`), and `ServerConfig` a `sections` field.

### Calling plans: typed inputs and outputs, `call` and `for_each`

A plan without a `terminal` is a *called* plan. It lists `inputs`, which
the caller sets before its first node runs, and `outputs`, which it hands
back; it has no decode, encode or terminal node. Two node kinds run one:

```toml
price = { call = "price_cart", inputs = { order = "order" }, outputs = { price_cents = "price_cents" } }
each  = { for_each = "items", as = "item", plan = "price_item",
          inputs = { discount_percent = "discount_percent" },
          outputs = { line_cents = "lines" }, concurrency = 4 }
```

- Values move by pointer: nothing is encoded or parsed. A `for_each` gives
  each run a clone of its element, a pointer copy for a `Vec<Arc<T>>`.
- `for_each` collects outputs in input order, runs at most `concurrency`
  at once, and with `on_error = "collect"` lists failed elements under
  `failed` as `ElementFailure { index, kind, message }`.
- The plans are checked when they load: types across the call, inputs
  never changed, outputs engraved on every path to the end, one end per
  call, no call cycles, and listeners route only to served plans.
- A failure in a called plan fails the calling node with the same kind, and
  a message naming the called plan and node.
- `Engine::call_with` and `forkline_testkit::run_called_plan` run a called
  plan from typed inputs, for tests.
- The book's Subplans page is now [Calling plans](docs/src/core/calling-plans.md);
  `cx.execute_plan` stays, for plans chosen at run time, and refuses a
  called plan.

**Breaking** for code that builds these by hand (plans files written for
rc.2 load unchanged):

- `PlanConfig::terminal` is an `Option<String>`, and `PlanConfig` has
  `inputs` and `outputs`. `NodeConfig::module` is an `Option<String>`,
  beside the new `call`, `for_each` and their settings;
  `NodeConfig::module(name)` builds a module node.
- `CompiledPlan::terminal` is an `Option<NodeId>`; `CompiledNode` has a
  `call` field; `KeyInfo` has a `list` field.
- `KeySpec` has a `list` field (`interface!` fills it), and every contract
  key type's `Vec` handling comes from it.
- `EngineError` has `CalledPlan`, `ServedPlan`, `Inputs` and `Failed`.
- Admin JSON: a plan's `terminal` is `null` for a called plan, which also
  lists `inputs` and `outputs`.

### HTTP/2 is off by default on HTTP listeners (**Breaking**)

An `[[http]]` listener now speaks HTTP/1.1 only. Set `http2 = true` to
also accept HTTP/2 without TLS (h2c, with prior knowledge) on the same
port, as before. This follows Spring Boot's `server.http2.enabled`, which is
off by default too.

- **Why.** Accepting both on one port means telling them apart by each
  connection's first bytes. hyper-util 0.1.22 does that through hyper's
  HTTP/1 parser, and an HTTP/1 request whose URL hyper rejects, followed by
  the HTTP/2 preface, gets no 400 and turns the connection into HTTP/2. An
  HTTP/1.1-only listener never looks for the preface.
- **Migrating.** If clients send h2c to an HTTP listener, add
  `http2 = true` to it. Without it, such a client sees its connection close.
- The admin listener is HTTP/1.1 only. gRPC listeners are unchanged
  (HTTP/2 only).

### Soaks cover every plan feature

- The HTTP soak runs a new server, `examples/soak`. Besides the orders
  example's plan, at the same rate as before so the numbers still compare,
  it runs `full` at 1,000 requests a second. Every request goes through a
  `call` and `for_each` in collect mode, a multibranch, a partial join that
  cancels paths, `spawn`, a detached path cut at the deadline, a thread
  pool, `execute_plan` and a gRPC call. A per-request seed varies the paths,
  and the plan checks its own answer: one wrong answer fails the soak, as
  does a node or a rare case that never ran.
- The Kafka soak runs `full` per record in one consumer group, and a
  batch-mode plan, checking each record and publishing one total per batch,
  in another.
- `kafka-load produce` takes an optional record value.

## 1.0.0-rc.2 (2026-12-02)

The first release on crates.io. Module contracts use new access words, so
modules written for rc.1 need their `interface!` blocks updated (below).

### Published
- The crates are on crates.io. Depend on them by version
  (`forkline = "1.0.0-rc.2"`) instead of from Git. The `forkline*` crates
  are released together and pin each other's exact version.

### Access words (**Breaking**)

A contract now says what a node does to each key with four words, in place
of eight:

| Word | The module | After it runs, the key |
| --- | --- | --- |
| `read key: T` | reads it, and needs it | is unchanged |
| `read key: Option<T>` | reads it if it is there | is unchanged |
| `engraved` | writes it, every time | is there, and nothing writes it again |
| `tentative` | may set or change it, or leave it alone | may or may not be there |
| `erased` | erases it, and may read it first | is gone |

- **Written once.** An engraved key is checked when the plan loads: no
  write of it may come after the engraving, or run in the same request and
  meet it at a join. Writes on different arms of one branch, on paths that
  never meet, and before the engraving are fine, unless the earlier value
  also goes round the engraving to a join, including through a join that
  may continue without the engraving's path. Where the quick rules can't tell,
  each combination of branch choices around the two writes is tried, up to
  `choice_cases`. The message names both writers and where they meet.
- **A simpler data check.** Only an engraving makes a key sure to be there,
  and nothing can change it after, so the data check no longer has rules for
  erasures, `on_conflict = "drop"` conflicts, or one write reaching a join
  along two routes. Its rare over-strict rejections under `"drop"` are gone;
  `on_conflict` now only decides what happens at run time when tentative or
  erased keys conflict.
- **Required reads return the value.** The getter of `read key: T` returns
  `&T`, not `Option<&T>`. The engine checks a node's required keys before it
  calls the module, in both of a join's views, and fails the node with an
  `Internal` error naming the key if one is missing; the testkit does the
  same and names the key (`TestError::Missing`). A terminal may only read
  keys as an `Option`, since it can run after a failure anywhere; the plan
  checks reject one that needs a key.
- **Erasing is its own word.** Only `erased` erases a key, with
  `erase_key()` (was `unset_key()`); `tentative` has no such method. A
  module that sets a key in some requests and erases it in others becomes
  two nodes on the arms of a branch, or writes the key tentatively as an
  `Option`.
- **One vocabulary in the API.** `Access::engraves` and `Access::erases`
  (were `promises` and `removes`), `forkline_core::missing_engraving` and
  `missing_engraving_error` (were `unkept_promise` and
  `unkept_promise_error`), `RequestMap::erase` (was `unset`), and the plan
  description's key lineage says `erased_by` (was `removed_by`). Messages say
  a node "erases" a key.
- The old words are a compile error that lists the new ones. To migrate:

  | Old | New |
  | --- | --- |
  | `in key: T` | `read key: T`, and drop the `Option` handling around its getter |
  | `opt key: T` | `read key: Option<T>` |
  | `out key: T` | `engraved`, or `tentative` if another node writes the key later or alongside |
  | `inout key: T` | `engraved` on the key's last writer, otherwise `tentative` |
  | `unset`, `optunset` | `erased` |
  | `outunset`, `inoutunset` | `tentative` if the node never erases the key; otherwise split it, as above |

  The plan description (`/admin/plans/{name}`, `graph --format json`) names
  the new words, with `read_optional` for `read key: Option<T>`. Plans and
  their TOML files don't change.
- `interface!` sees `Option<T>` in a type passed in by another macro.

### Changes
- The admin listener runs on its own Tokio runtime, on `forkline-admin`
  threads (`[admin] worker_threads`, default 2), so admin work never holds
  up a traffic thread (it still shares the machine's cores) and `/healthz`
  and `/readyz` answer while every traffic thread is busy. `/metrics` is encoded on that runtime's blocking pool
  (`[admin] blocking_threads`, default 2); reload and rollback run on the
  main runtime's blocking pool.
- The compatibility policy covers the JSON of the admin endpoints
  (`/admin/snapshot`, `/admin/plans`, `/admin/plans/{name}`, `.../stats`);
  the HTML pages and Rust type name strings are not covered.
- The book has a page on the plan graph, and the plan pages show diagrams
  drawn from the book's plans; a test fails when one is out of date.
- The book's Branching and Plans pages describe where a branch's arms may
  meet without a join and the data check's rules where links meet; the
  `quote` example's arms link straight to `encode`.
- A node with several incoming links may be an ordinary module when only one
  path can reach it, as where a branch's arms meet: no empty join is needed.
  A join is still required where two paths can arrive (after a fork, a
  multibranch, or an arm that forks), and the message names both paths. A
  divergence point that owns no join saves no base map, so a branch arm's
  first `key_mut()` changes the value in place instead of copying it: with a
  1 MB value, 8.2 µs per request against 28.6 µs with a join after the
  branch (`cargo bench -p forkline-engine --bench branch`).
- A fork's base map is no longer held until the request ends. The last of the
  fork's joins to get a path takes it instead of copying it, so a value
  replaced or erased after the join is freed then. A fork with one join
  also skips one copy of the map per request.
- The load-time data check counts a key as written where links meet only if
  every request that gets there wrote it: after a fork, written on any path;
  after a branch, on every arm; after a multibranch, before it (it may choose
  no arm). Before, it took the union everywhere, so a plan whose node read a
  key it needs after a branch that only one arm wrote loaded, and failed at
  run time. Such plans are now rejected, and the message names the path that
  doesn't write the key, or the node that may erase it.
- Joins and the terminal are counted in `forkline_node_duration_seconds`
  like path nodes: one join observation per arriving path, one terminal
  observation per failed request. The graph page showed them as idle.
- The admin server has a plan graph page (`/admin/`, then
  `/admin/plans/{name}/graph`): the plan drawn, each node's contract and
  what it uses, and live per-node health from `/admin/plans/{name}/stats`
  (calls/s, p50, p99, errors, requests inside), coloured against the plan's
  time budget. At most 4 admin requests other than the probes run at once.
- New metrics: `forkline_node_in_flight{plan,node}`,
  `forkline_service_waiting{service}` (calls waiting at the concurrency
  limit) and `forkline_service_breaker_open{service}`.
- Duration histograms (requests, nodes, pool waits, service calls) record
  with atomic operations instead of a lock, and can be read back
  (`forkline_core::Durations`, `Engine::plan_stats`,
  `forkline_core::pool::stats`, `forkline_services::metrics::stats`). The
  `/metrics` output is unchanged.
- `forkline_services::layered_named` builds a client stack whose limit and
  breaker report under the service's name; the built-in HTTP and gRPC
  clients use it.
- `scripts/admin-load-check.sh` runs nightly: serving p99 while a client
  fetches the graph page, stats and `/metrics` 200 times a second, against
  the same traffic without it; it fails if p99 rises more than 0.1 ms. On an
  M5, p99 rose from 0.59 to 0.62 ms. A client sending as fast as it can
  measures the machine rather than the server: on a 4-core CI runner, 9,700
  admin requests a second doubled p99 by taking the server's cores.
- Plans can be drawn: `forkline-plan graph FILE --plan NAME` (structure only)
  and `<service> graph --plan NAME` (with kinds and detached paths, or the
  full description with `--format json`), as SVG, DOT or Mermaid. The layout
  is layered and the same plan always draws the same; a 500-node plan takes
  about 2 ms on an M5 (`cargo bench -p forkline-plan --bench layout`).
- `GET /admin/plans` lists the running plans, and `GET /admin/plans/{name}`
  describes one: nodes, links, each node's contract, key lineage, the
  services and pools each node resolved, detached leaves and load-time
  warnings (`forkline_plan::describe`). Node `config` tables are left out
  unless `[admin] show_config = true`. Descriptions are built once per
  snapshot.
- The book's notify example has every channel write the same `receipt`
  key, with no renames; the join folds each path's receipt into a list and
  erases `receipt`, so its change wins over the paths' and they don't
  conflict.
- `interface!` generates `key_or_default()` for `engraved` and `tentative`
  keys whose type has `Default`: mutable access that stores the default first if the key is
  absent, like `HashMap::entry(k).or_default()`.
- Plans get load-time warnings, logged at load and reload and printed by
  `check` (`CompiledPlan::warnings`). The first: a branch on the only route
  to the reply with an arm that can't reach the encode node, which fails every
  request that takes it.
- `cargo bench -p forkline-engine --bench spawn` measures forks with and
  without `spawn = true` (paths that do nothing, wait, or compute), alone, at
  peak and at a steady 70% load. The book's Branching page now says when to
  set `spawn` and what it changes, and the Performance page has the results.
- `spawn = true` is accepted on a multibranch, whose chosen paths then run on
  their own tasks, as a fork's do. It is still rejected on a branch.
- The scheduling property test also runs every random plan on a 4-thread
  runtime, with `spawn` set at random on forks and multibranches, and its
  plans now include multibranches.
- HTTP routes accept GET as well as POST; the raw query string is in the new
  `RequestEnv::query` field (`None` for gRPC, TCP and in-process calls).
- Outbound gRPC calls send `grpc-timeout` with the time left before the
  request's deadline, computed again on each retry. `GrpcRequest` has a new
  `deadline` field, so code that builds one must set it.
- `benchmarks/kafka-vs-spring`: the same Kafka-publishing GET service in
  Forkline and Spring MVC, with a runner that compares CPU, memory, latency
  and throughput, both waiting for Kafka's acknowledgement and fire and
  forget (`--mode async`, which also times the backlog's drain). A manual
  run, before each release; CI doesn't build it.
- `App::check_files` runs every check `serve` runs at startup without
  serving, inside or outside a Tokio runtime, and `App::assert_files_valid`
  turns it into a test assertion, so a broken plan fails `cargo test`. The
  `check` command now uses it; both examples test their shipped plans this way.
- Named thread pools: `[pools.<name>]` in `server.toml` (`threads`, default
  one per core; `queue`, default 1024) creates a fixed pool with a bounded
  queue at startup. Modules get one with `cx.pool(name)` while they are built,
  so a missing pool rejects the plan at load, and run work with `Pool::run`,
  which waits without holding a worker thread, stops waiting at the deadline
  or on cancellation, skips jobs whose request gave up while queued, survives
  panics, and refuses at once when the queue is full. Pools drain at shutdown
  and report `forkline_pool_*` metrics.
- HTTP listeners take `header_read_timeout_ms` (HTTP/1: time to send a
  request's headers, counted from the start of the connection or the end of
  the previous response) and `idle_timeout_ms` (no request in flight), both
  60 s by default as in Spring MVC on Tomcat. Before, neither existed:
  `axum::serve` configures no timer, so hyper's 30 s header timeout was off,
  and a client could hold a connection forever by sending nothing. The HTTP
  and admin listeners now run on Forkline's own accept loop (hyper-util),
  which also closes every connection when the drain cut-off aborts it.
- gRPC and TCP listeners take `idle_timeout_ms` (default 60 s) too. Neither
  closed idle connections before: tonic's server has no idle timeout, and a
  gRPC client that never sent the HTTP/2 preface, or a TCP client that sent
  nothing or trickled a frame, held its connection forever (found by the
  listener contract suite). The gRPC listener now runs on the same accept
  loop as HTTP, HTTP/2 only; tonic still decodes the calls. A connection
  asked to close that hasn't a second later with nothing in flight is
  dropped, so a silent client can't hold up shutdown either.
- Blocking detector. The engine times every poll of every node; one longer
  than the threshold (`Engine::set_slow_poll`, `[runtime] slow_poll_ms`,
  default 10 ms, 0 off) adds to `forkline_node_slow_polls_total{plan,node}`
  and logs a warning naming the plan and node, at most once per node every
  10 s. Waiting never counts, nor does a poll that panicked (the first
  unwind in a process can take 100 ms; the panic is reported as one). It
  reuses the node-duration clock reads; the benchmark gate shows no
  change beyond 10% (the 8-way fan-out, whose joins are timed separately,
  +8%). `FORKLINE_PANIC_ON_SLOW_POLL_MS` makes a longer poll panic naming
  the node; Forkline's own tests run with 50 ms (`.cargo/config.toml`).
  `Harness::max_poll` fails a module test with `TestError::Blocked`. Built
  with `--cfg tokio_unstable`, the server also times every task poll
  (`forkline_task_slow_polls_total`, logged with the spawn location), which
  `scripts/blocking-check.sh` checks nightly under load.
- Fuzzing through the real server: `http_request` (any bytes into an HTTP
  listener connection, HTTP/1.1 or h2c) and `grpc_frames` (any HTTP/2 frames
  into a gRPC listener connection) run the listeners' connection code over an
  in-memory stream and check that it never panics, always closes, answers
  with well-formed HTTP/1 or HTTP/2, and leaves no task behind. Each target
  now fuzzes for 30 minutes nightly; the corpus is kept between runs and
  pull requests' 60-second run starts from it.
- HTTP/2 conformance: `scripts/h2spec-check.sh` runs h2spec 2.6.0 against
  the echo example's HTTP listener (h2c) and gRPC listener, nightly. Of 146
  tests per listener, HTTP passes all but one and gRPC all but four, none a
  Forkline defect: an invalid preface ends in a reset rather than a GOAWAY
  (both), gRPC answers body-less requests trailers-only where h2spec expects
  a DATA frame (two tests), and the concurrency test never exceeds the limit
  because gRPC closes each stream at once. A reset-versus-close race after a
  client's GOAWAY fails two more tests now and then. Each is listed with its
  reason in `scripts/h2spec-allow.txt`; any other failure fails the job.
- 30-minute soak in the nightly CI run: the orders example at 5,000
  req/s. It and the benchmark gate run only when `main` changed in more than
  docs (`*.md`, licence files, the manual Kafka benchmark) since the last
  successful nightly run; a manual run can force the soak and set its
  length (`soak_minutes`, up to 330). `scripts/soak.sh` now runs on Linux too (threads and
  file descriptors from `/proc`), also fails when file descriptors or threads
  grow, when answers are not 2xx, or when the server panics or stops, keeps
  oha's errors, and writes `summary.txt`. Memory fails only past 10% and
  8 MB: on a 12 MB process the allocator's steps alone exceed 10%.
  File descriptors and threads are compared by their floor (the lowest
  count per quarter), since connection pools make the peaks swing: on
  GitHub the outgoing pool to the backend moved between about 20 and 126
  connections while incoming connections stayed at 64.
- A reference book in `docs/` (mdBook), modelled on the Spring WebFlux
  reference: Getting started (with a Spring concept map), Core, Services,
  Server, Testing and an appendix of every config key, metric and error kind.
  Its samples are the `docs/snippets` crate, whose tests run them and fail
  when a config key or metric is missing from the appendix; CI builds the book
  and checks its links. The README is now a short front page, and the crate
  layout and development checks moved to `CONTRIBUTING.md`. The book and the
  API docs are published to GitHub Pages from `main`
  (https://xihe92.github.io/forkline/).
- The compatibility policy: Semantic Versioning from 1.0.0 over the public
  Rust API, the three config formats, and metric and label names; release
  candidates are not covered; the minimum Rust version rises only in a minor
  release, announced six months ahead.
- `jemalloc` feature: `/metrics` exports jemalloc's statistics
  (`forkline_allocator_allocated_bytes`, `_active_bytes`, `_resident_bytes`)
  through `tikv-jemalloc-ctl` (TiKV). The orders example has a
  `jemalloc` feature; the nightly soak runs on it and fails if the floor of
  allocated bytes grows more than 10% and 2 MB. A 5.5-hour soak on the system
  allocator showed resident memory step from 14 to 17 MB after a pause on the
  runner and stay there: memory glibc kept for reuse, which RSS alone can't
  tell from a leak.
- `ErrorKind::Overloaded` (HTTP 503, gRPC `RESOURCE_EXHAUSTED`, TCP status 4)
  for work refused because a resource is full, such as a pool's queue.
- `check --config server.toml`, and a `config` argument on `App::check_files`
  and `App::assert_files_valid`: with it, plans are also checked against the
  configured pools and the plans the listeners serve. Both examples pass their
  `server.toml`.

- Licensed under MIT OR Apache-2.0 (`LICENSE-MIT`, `LICENSE-APACHE`); every
  crate declares `license` and `repository`. The repository is public at
  https://github.com/xihe92/forkline.

### Fixes
- A reload or rollback that removes a plan a listener serves is now rejected
  (`Engine::require_plans`, set when the server binds). Before, it was
  accepted and the route answered 404 "plan not loaded".
- A module that fails once the deadline has passed (typically a service call
  bounded by the same deadline) is reported as `Deadline` (504), not `Module`
  (500); which one you got used to depend on which timer fired first.
- gRPC service calls that fail after the request's deadline report
  `ServiceErrorKind::Deadline` instead of `Cancelled` or a retryable `Timeout`
  (backends now see our `grpc-timeout` and give up at the same moment).
- A request cancelled before its reply reports `ErrorKind::Cancelled` (503)
  instead of `Internal`.
- HTTP listeners take `max_body_bytes` (default 2 MiB, axum's previous
  implicit limit); larger bodies get 413.
- A TCP listener kept its listening socket open while draining, so the
  kernel went on accepting connections that were never served. It now closes
  as soon as shutdown starts, like the HTTP and gRPC listeners (found by the
  listener contract suite).
- A join no longer reports a false conflict when the inner paths of a nested
  fork reach an outer join directly: a change made before the inner fork
  counted once per inner path. Paths that hold the same value (inherited from
  one change, or the key erased on each) now count as one change. Before,
  the request failed with `merge_conflict`, or with `on_conflict = "drop"`
  the key was silently dropped.
- The plan data check missed ways a key can be absent where paths meet, so
  plans that could read a missing key a node needs were accepted: a fork
  path that erases the key, while another writes it; two fork paths that
  write it under `on_conflict = "drop"` (a conflict drops it); a conflict dropped
  inside a fork arm; and a fork path that writes it but may stop at a branch
  or multibranch before the join. The check now follows the merge rules key
  by key, and accepts, as it should, a key every arm of a multibranch writes
  (with no arm chosen, the join doesn't run) and joins fed twice by one write.
  A node that isn't a join, where only one path arrives, needs the key on
  every incoming link.
- Five more ways module code could break the guarantee that a key a node
  needs is there, each in a plan the checks accepted
  (`crates/forkline-engine/tests/guarantees.rs`):
  - **Breaking:** `Join::on_path` takes the path's view by shared reference,
    `path: &FooIo<'_>`. A join that wrote into the path's view, instead of
    `merged`, made each arrival's write a separate change: every request
    failed with `merge_conflict`, or under `"drop"` lost the key. It no
    longer compiles.
  - **Breaking:** a join that may continue before every path arrives is a
    `PartialJoin` (registered with `partial_join`), whose `on_path` returns
    `JoinStep`. `Join::on_path` returns `Result<(), NodeError>`: a `Join`
    waits for every path and can't return `Done`. The plan checks counted on
    every path arriving, so a key written on a path a join continued without
    was missing downstream; after a `PartialJoin` they now count only keys
    every path brings.
  - `Done` cancelled every running path that could reach the join, including
    paths that also led elsewhere, so another join lost what they brought.
    It now cancels only the paths that lead to this join alone.
  - A join's own required reads were checked against the merged result, but
    `on_path` runs before the merge. They must now be on every incoming link
    and where the paths parted.
  - A failure on a detached path ended that path only, so a detached join
    after it fired without it. It now stops every join the failed path could
    have reached.
  - **Breaking:** a module that declares a key `engraved` and returns
    without it fails (`ErrorKind::Module`), in the engine and the testkit.
    Declare a key written only sometimes `tentative`.
- An ordinary node fed by two arms of a branch nested inside another
  branch's arm was rejected as a place two paths meet, though only one path
  can arrive.
- The data check rejected some plans whose reads always find their key,
  where telling needs knowing which arm a branch took past where its arms
  meet (say, a branch whose arms feed two joins, one feeding the other). When
  its rules reject a read, it now tries each combination of the branch
  and multibranch choices before the read, and rejects it only if one leaves
  the key missing. The message names that combination: "reads `price`, but
  when `route` picks `express`, nothing on the way writes it". A new plan
  setting, `choice_cases` (default 1024; 0 turns it off), caps the
  combinations tried for one read; past it the read is rejected as before.
  A read that needs all 1,024 takes about 18 ms to check. Some plans that were
  rejected now load; none that loaded is rejected. **Breaking** for code that
  builds `PlanConfig` with a struct literal: it has a new field.
- The raw request body is released as soon as the decode node returns.
  Before, it stayed alive until the first fork, or to the end of a plan with
  no fork, so a 1 MB request held 1 MB more than its parsed form (patch).

### Tests
- Engine: failing and panicking joins, panics in every node kind including
  the error node, detached paths cancelled at the deadline, a multibranch
  that picks nothing, late arrivals at a fired join, the deadline between
  nodes, `cx.blocking`, dropped requests aborting spawned paths, reloads
  that replace services, served plans across reload and rollback.
- Server: every outcome on HTTP, gRPC and TCP; admission on every protocol;
  freed admission slots on client disconnect; the drain cut-off on gRPC and
  TCP; detached paths waited for and abandoned at shutdown; `server.toml`
  validation; the TCP adapter's owed responses, abandoned pipelines and
  in-flight limit.
- CLI: `check` and `serve` exit codes, reload on SIGHUP and on file change,
  rejected reloads, clean exit on SIGTERM (the real binary); `App` reloads of
  plans and services from files; the `forkline-plan check` binary.
- Services: breaker half-open behaviour, queueing at the concurrency limit,
  HTTP 502/504 retried and 500 not, gRPC status mapping, deadline,
  cancellation and connection failures, `services.toml` shape errors.
- Correctness against models (see the book's "How Forkline is tested for
  correctness"): `forkline-engine/tests/semantics.rs` and `graphs.rs` run
  generated plans, nested and arbitrary graphs, through the engine and a
  reference model, comparing the reply and the map every node saw;
  `forkline-plan/tests/rules.rs` checks the meeting rule and the data check
  against every choice of every branch. Each test was run against
  deliberately broken copies of the code it covers until all were caught
  (behaviour-preserving changes excepted). The nightly run repeats them with
  more cases.
- CI fails below 88% line coverage (90% today, up from 81%).
- Tests run with cargo-nextest (`.config/nextest.toml`): one process per
  test, a warning after 60 s and a kill after 3 minutes that names the hung
  test, no retries, and a JUnit report kept when the CI job fails. Doc tests
  still run with `cargo test --doc`. CI is Linux only.
- The benchmark gate moved from pull requests to a nightly workflow
  (`.github/workflows/nightly.yml`), which benchmarks `main` against the
  commit the previous successful nightly run tested, back to back in one job,
  reruns once before failing on a regression over 10%, and skips when `main`
  hasn't changed. Pull requests compile the benchmark code through clippy's
  `--all-targets`. The
  latency run now fails when the 7-node fork/join plan's p99 is over 50 µs.
- Leak checks: every server test that stops its server checks that no
  request is still in flight on any listener or in admission control while
  it serves, and after shutdown that no detached path, no extra task and
  (under nextest) no extra file descriptor is left. Every async engine test
  checks that no task outlives its requests, and so does each generated plan
  in the scheduling property test. Checked by leaking an admission slot, a
  task and a socket on purpose: each fails the suite.
- Listener contract suite (`crates/forkline-server/tests/contract.rs`): one
  client over HTTP, gRPC and TCP runs the same cases on every listener, as
  Spring runs one suite on Tomcat, Jetty and Netty. Outcomes; admission;
  a client leaving mid-request; a request in flight at shutdown completing,
  one past the drain timeout cut off, idle and silent connections not
  holding up shutdown, a stop racing startup, new connections refused while
  draining; body, message, frame and header limits; silent, trickling and
  idle clients; HTTP request smuggling (both lengths, two lengths, bad
  chunks, bad methods and header names), garbage HTTP/2 frames, HTTP/1 and
  non-gRPC requests on the gRPC port, truncated and empty TCP frames;
  keep-alive, h2c and TCP half-close. The per-protocol outcome, admission and
  drain cut-off tests moved into it. It found the TCP listener accepting
  while draining and the missing gRPC and TCP idle timeouts. Two behaviours
  are by design and documented in the tests: a request with both
  Content-Length and Transfer-Encoding is read by Transfer-Encoding and the
  connection then closed (RFC 9112 6.3), and a TCP request whose client left
  runs to its end, since a closed and a half-closed connection look the same.

### Before 1.0.0
- Run `scripts/soak.sh` for 24 hours on production-like hardware.
- Add `cargo semver-checks` to CI once the crates are published.

## 1.0.0-rc.1 (2026-11-20)

First release candidate. Everything in the implementation plan is built;
see "Before 1.0.0" for what remains.

### Engine
- Plans as TOML graphs: decode, module, branch, multibranch, fork (implicit),
  join, encode and terminal nodes.
- Load-time validation that reports every problem at once: graph rules,
  module kinds by position, key types across modules, renames, module config,
  services, and data flow (`in` keys written upstream on every path).
- Scheduler: straight runs inline on the request's task; forks concurrent on
  that task or spawned (`spawn = true`); joins fire once no live path can
  reach them, or early on `Done`, which cancels the remaining paths.
- Merge rules relative to the join's immediate dominator, with nested-fork
  bookkeeping; `on_conflict = "error"` (default) or `"drop"`.
- Deadlines (plan budget or a shorter inbound deadline), request-wide
  cancellation, panic isolation, detached paths, subplans with a nesting limit.
- Snapshots pinned per request; atomic reload; rollback over the last N
  snapshots; stale-request shedding.

### Services
- `services.toml` with built-in `http` (reqwest) and `grpc` (tonic, raw
  bytes) kinds plus kinds registered in code.
- Layer stack: per-attempt timeout, budgeted retry, circuit breaker,
  concurrency limit with optional shedding. Optional `tls` feature.
- Services resolved while modules are built, so a missing or mistyped
  service rejects the plan at load.
- W3C `traceparent` / `tracestate` forwarded on outbound calls.

### Server
- HTTP (axum), gRPC (tonic, raw bytes, `grpc-timeout` honoured) and
  length-delimited TCP (ordered pipelining) adapters.
- Admin listener with IP allowlist: health, readiness, Prometheus metrics,
  snapshot, reload, rollback. Reload also on SIGHUP and file change.
- Red/green admission control with immediate refusal.
- Graceful drain: readiness flip, drain timeout, then cut-off.
- Features: `otlp` (trace export, inbound trace context), `console`
  (tokio-console), `jemalloc`.

### Tooling
- `forkline-testkit` to run one module with typed inputs and mock services.
- Property tests (merge rules, scheduling invariants), fuzz targets (plans,
  configs, TCP frames), criterion benchmarks, a latency run, a soak script.
- CI: fmt, clippy `-D warnings`, tests, MSRV 1.88, cargo-deny, feature
  builds, a 10% benchmark-regression gate on pull requests, a short fuzz run.

### Fixed during hardening
- The first metrics exporter buffered every histogram sample until a scrape,
  so memory grew with traffic (found by the soak test).

### Dependency review
- Metrics now use the official Prometheus client (`prometheus-client`,
  maintained by the Prometheus project) instead of `metrics` and
  `metrics-exporter-prometheus`. `/metrics` serves OpenMetrics text; metric
  names are unchanged.
- The admin allowlist parses networks with the standard library instead of
  `ipnet`.
- The `mimalloc` feature is removed; `jemalloc` (TiKV) remains.
