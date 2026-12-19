# Metrics reference

`GET /metrics` on the admin listener returns every metric in the OpenMetrics
text format. Counters carry the `_total` suffix there. Durations are
histograms in seconds.

## Requests and nodes

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `forkline_requests_total` | counter | `plan`, `outcome` | Requests by outcome: `ok`, `error`, `bad_request`, `deadline`, `shed`; a called plan counts each run |
| `forkline_request_duration_seconds` | histogram | `plan` | Request duration; for a called plan, each run's |
| `forkline_node_duration_seconds` | histogram | `plan`, `node` | Node duration |
| `forkline_node_in_flight` | gauge | `plan`, `node` | Requests inside the node now; the slow node in a chain holds the most |
| `forkline_node_errors_total` | counter | `plan`, `node`, `kind` | Node failures by [error kind](error-kinds.md) |
| `forkline_node_slow_polls_total` | counter | `plan`, `node` | Polls that held a worker thread longer than `slow_poll_ms` |
| `forkline_merge_conflicts_total` | counter | `plan`, `node`, `key` | Keys changed on several paths and not resolved by the join |

## Listeners

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `forkline_inflight_requests` | gauge | `listener` | Requests in flight, such as `listener="http:0.0.0.0:8080"` |
| `forkline_admission_refused_total` | counter | `listener` | Requests refused by admission control |
| `forkline_task_slow_polls_total` | counter | none | Task polls longer than `slow_poll_ms`; counted only in builds with `--cfg tokio_unstable` |

## Services

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `forkline_service_call_duration_seconds` | histogram | `service`, `outcome` | Service calls, `ok` or `error` |
| `forkline_service_waiting` | gauge | `service` | Calls waiting for a slot under `concurrency_limit` |
| `forkline_service_breaker_open` | gauge | `service` | 1 while the circuit breaker is open or trying a call, else 0 |

## Thread pools

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `forkline_pool_threads` | gauge | `pool` | Threads in the pool |
| `forkline_pool_queued` | gauge | `pool` | Jobs waiting for a thread |
| `forkline_pool_busy` | gauge | `pool` | Threads running a job |
| `forkline_pool_jobs_total` | counter | `pool`, `result` | Jobs by result: `done`, `refused` (queue full), `panicked`, `skipped` (the request gave up while the job was queued) |
| `forkline_pool_wait_seconds` | histogram | `pool` | Time jobs waited in the queue |

## Reloads

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `forkline_reloads_total` | counter | `result` | Snapshot loads: `ok`, `error`, `rollback` |
| `forkline_snapshot_version` | gauge | none | Version of the snapshot serving requests |

## Kafka (with the Kafka source)

`source` is the consumer group.

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `forkline_kafka_records_total` | counter | `source`, `topic`, `outcome` | Records by outcome: `ok`, `dead_letter`, `stopped` |
| `forkline_kafka_lag` | gauge | `source`, `topic`, `partition` | Records not yet committed: the partition's high watermark less the committed offset, from librdkafka's statistics every 5 s |
| `forkline_kafka_in_flight` | gauge | `source` | Records fetched and not finished |
| `forkline_kafka_paused_partitions` | gauge | `source` | Partitions paused, at `max_in_flight` or stopped |
| `forkline_kafka_retries_total` | counter | `source`, `topic` | Retries of failed runs |
| `forkline_kafka_dead_letters_total` | counter | `source`, `topic` | Records sent to the dead-letter topic |
| `forkline_kafka_commits_total` | counter | `source`, `result` | Offset commits: `ok` or `error` |
| `forkline_kafka_rebalances_total` | counter | `source` | Rebalances this member took part in |
| `forkline_kafka_batch_records` | histogram | `source`, `topic` | Records per batch, in batch mode |
| `forkline_kafka_batch_duration_seconds` | histogram | `source`, `topic` | Run time per batch, in batch mode |

## Memory (with the `jemalloc` feature)

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `forkline_allocator_allocated_bytes` | gauge | none | Bytes in live allocations |
| `forkline_allocator_active_bytes` | gauge | none | Bytes in the pages holding live allocations |
| `forkline_allocator_resident_bytes` | gauge | none | Physical memory jemalloc holds, including freed pages not yet returned |
