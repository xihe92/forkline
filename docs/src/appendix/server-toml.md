# server.toml reference

`server.toml` configures the process: listeners, admission control, reloads,
shutdown, thread pools, the runtime and telemetry. It is read once at startup;
changes need a restart. Unknown keys are rejected.

## A complete example

```toml
{{#include ../../snippets/reference/server.toml}}
```

## Sections

### `[[http]]`, one per HTTP listener

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `addr` | address | required | Address and port to bind |
| `routes` | table | `{}` | Path (starting with `/`) to plan name; each runs on GET and POST |
| `max_body_bytes` | integer | `2097152` | Largest request body; larger gets 413 |
| `header_read_timeout_ms` | integer | `60000` | Time a client may take to send a request's headers (HTTP/1) |
| `idle_timeout_ms` | integer | `60000` | Close a connection with no request in flight for this long |
| `http2` | boolean | `false` | Also accept HTTP/2 without TLS (h2c, prior knowledge) on the same port |

### `[[grpc]]`, one per gRPC listener

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `addr` | address | required | Address and port to bind |
| `methods` | table | `{}` | Method name to plan name; `Quote` serves `/forkline.v1.Plans/Quote` |
| `idle_timeout_ms` | integer | `60000` | Close a connection with no call in flight for this long |

### `[[tcp]]`, one per TCP listener

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `addr` | address | required | Address and port to bind |
| `plan` | string | required | Plan every frame runs |
| `max_frame_bytes` | integer | `1048576` | Largest frame; a larger one ends the connection |
| `max_in_flight_per_connection` | integer | `32` | Pipelined requests per connection |
| `idle_timeout_ms` | integer | `60000` | Close a connection idle this long |

### `[admin]`

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `addr` | address | required | Address and port to bind; keep it private |
| `allow` | list of networks | `["127.0.0.1/32", "::1/128"]` | Callers allowed; others get 403 |
| `worker_threads` | integer | `2` | Threads of the admin server's own runtime; at least 1 |
| `blocking_threads` | integer | `2` | Threads for admin work that grows with your data, such as encoding `/metrics`; at least 1 |
| `show_config` | boolean | `false` | Include each node's `config` table in `/admin/plans/{name}`; config tables can hold tokens or internal addresses |

### `[admission]`

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `red` | integer | required | Requests in flight at which new requests are refused |
| `green` | integer | required | Requests in flight at which admission resumes; below `red` |
| `max_queue_ms` | integer | none | Shed requests that waited longer than this to start |

### `[reload]`

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `history` | integer | `5` | Previous snapshots kept for rollback |
| `watch_interval_ms` | integer | `0` | Check the plans and services files this often and reload on change; 0 is off |

### `[shutdown]`

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `drain_timeout_ms` | integer | `10000` | Time for in-flight requests, then detached paths, to finish |

### `[pools.<name>]`, one per thread pool

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `threads` | integer | one per core | Threads in the pool |
| `queue` | integer | `1024` | Jobs that may wait; more are refused with `Overloaded` |

### `[runtime]`

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `worker_threads` | integer | one per core | Tokio worker threads |
| `max_blocking_threads` | integer | Tokio's default (512) | Cap on the pool behind `cx.blocking` |
| `slow_poll_ms` | integer | `10` | Report a node that holds a worker thread this long in one poll; 0 is off |

### `[telemetry]`

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `log_format` | `"text"` or `"json"` | `"text"` | Log line format |
| `filter` | string | `"info"` | tracing filter directive; `RUST_LOG` overrides it |
| `otlp_endpoint` | string | none | OTLP/gRPC collector for traces (needs the `otlp` feature) |
| `service_name` | string | `"forkline"` | Service name reported with traces |

### `[[kafka]]`, one per Kafka consumer-group member

Only in a server built with the Kafka source (see
[Consuming from Kafka](../kafka/consuming.md)).

```toml
{{#include ../../snippets/reference/kafka.toml}}
```

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `brokers` | string | required | Bootstrap brokers, `host:port,host:port` |
| `group` | string | required | Consumer group |
| `routes` | table | required | Topic to plan |
| `consumers` | integer | `1` | Group members this process runs for the section; see [How many consumers](../kafka/consuming.md#how-many-consumers) |
| `ordering` | `"partition"`, `"key"` or `"none"` | `"partition"` | One record per partition at a time; one per key; or up to `max_in_flight` at once |
| `max_in_flight` | integer | `256` | Records fetched and not finished, per partition, before the partition is paused |
| `commit_interval_ms` | integer | `1000` | How often finished offsets are committed |
| `retry` | `{ attempts, backoff_ms, max_backoff_ms }` | `{ 3, 200, 5000 }` | Tries in all (the first included), and the pause before each retry, doubling up to the maximum |
| `attempts` | integer | `3` | In `retry`: tries in all, the first included |
| `backoff_ms` | integer | `200` | In `retry`: pause before the first retry |
| `max_backoff_ms` | integer | `5000` | In `retry`: the longest pause |
| `dead_letter` | string | none | Topic for records whose last attempt failed; without it, the partition stops |
| `batch` | `{ max_records, max_wait_ms }` | none | Batch mode: one plan run per batch (see [Batch mode](../kafka/batch.md)) |
| `max_records` | integer | required in `batch` | The most records in one batch |
| `max_wait_ms` | integer | required in `batch` | How long a batch waits for more after its first record |
| `client` | table of strings | `{}` | librdkafka consumer settings, passed as they are; Forkline sets `bootstrap.servers`, `group.id`, `enable.auto.commit`, `enable.auto.offset.store` and `partition.assignment.strategy` itself |

## Rules

- At least one HTTP, gRPC or TCP listener, or a source such as `[[kafka]]`.
- Every route, method and TCP `plan` names a plan in `plans.toml`.
- Timeouts, sizes, `threads` and `queue` are greater than 0.
- Pool names are letters, digits, `_` and `-`.
- `allow` entries are valid networks or addresses.
