# Consuming from Kafka

A Kafka source runs a plan once per record of a topic, the way an HTTP
listener runs one per request. It is one member of a consumer group: Kafka
spreads the topic's partitions over the group's members, and each member runs
the records of the partitions it was given.

> **If you know Spring:** this is Spring Cloud Stream's Kafka binder, or a
> `@KafkaListener`. The table at the end of this page maps the settings.

## Adding the source

The source and the `kafka` service kind are in the `forkline-kafka` crate,
which builds librdkafka, Confluent's C client, from source: building needs a
C compiler and `make`. Register both in `main`:

```rust
{{#include ../../snippets/src/kafka.rs:main}}
```

Then each `[[kafka]]` section of `server.toml` is one member of a consumer
group:

```toml
{{#include ../../snippets/kafka/server.toml:source}}
```

`routes` maps each topic to the plan that runs its records. A server may
have Kafka sources and no listener at all. Every key is in the
[server.toml reference](../appendix/server-toml.md#kafka-one-per-kafka-consumer-group-member).

## A record as a request

The plan has the shape of any served plan, decode to encode:

```toml
{{#include ../../snippets/kafka/plans.toml:plan}}
```

- **The body** is the record's value. A tombstone (a record with no value)
  has an empty body.
- **`cx.env()`** has `protocol` `Kafka`, `route` the topic, and `kafka`: the
  record's topic, partition, offset, key, headers, timestamp, and whether it
  is a tombstone. Headers whose names and values are valid HTTP headers are
  also in `metadata`, so a `traceparent` header continues the trace.
- **The outcome** is the encode node's reply status: success counts the
  record as done, and the body is thrown away. `forkline_kafka::Ack` is an
  encode module that answers with an empty success; a plan that fails goes to
  its terminal node, whose reply says how.
- **The deadline** is the plan's `time_budget_ms`, for each record.

```rust
{{#include ../../snippets/src/kafka.rs:receipt}}
```

## One task per partition

When the group gives this member a partition, the source starts one Tokio
task for it, which takes the partition's records in offset order. Different
partitions run in parallel, on the server's worker threads; there is no
thread per partition. `ordering` says how records of one partition may
overlap:

| `ordering` | Records of one partition | Use it when |
| --- | --- | --- |
| `partition` (default) | One at a time, in offset order | Order matters within the partition, as in Spring's default container |
| `key` | One at a time per key, in offset order per key; different keys at once | Order matters per key (an account, an order id), and a partition holds many keys |
| `none` | Up to `max_in_flight` at once | Order doesn't matter |

## How many consumers

A `[[kafka]]` section runs one consumer by default: one member of the group,
with its own connections to the brokers, its own fetching, and its own
thread for the group's rebalances and statistics. One consumer already runs
every partition it owns in parallel, one task each, so to process more at
once you usually add **partitions** (the most records that run at once, with
`ordering = "partition"`), **instances** of the server, or relax
`ordering`; not consumers.

`consumers = N` runs N members of the group in the process instead, and
Kafka splits the section's partitions between them. It helps when fetching
is the limit rather than the plans: very many small records, or records
compressed with gzip or zstd, where each consumer decompresses on one
librdkafka thread per broker. Before raising it, check that a
`rdk:broker` thread is busy while the worker threads are not. What each
member costs:

- **Rebalances:** each member is one more in the group. Starting or
  stopping a server moves partitions for N members at once, and stopping
  one member's partitions can pass to another member in the same process
  while it shuts down.
- **Idle members:** partitions are split between all members of the group,
  across every instance. With 6 partitions, 3 instances and `consumers = 3`,
  3 of the 9 members get nothing.
- **Resources:** N sets of connections, librdkafka threads, heartbeats
  and commits.

The members share the section's settings, plans and dead-letter producer;
`max_in_flight` applies to each partition, whichever member owns it. A group
is written once: two sections with the same `group` are refused, since
`consumers` says it in one place. `/admin/sources` lists each member, with
its number (`member`) and the partitions it owns; the
`forkline_kafka_in_flight` and `forkline_kafka_paused_partitions` gauges add
up every member of the section.

## Offsets and at-least-once delivery

A record's offset is committed only after its plan succeeded, including the
broker's acknowledgement of anything the plan published (see
[Publishing to Kafka](publishing.md)). Each partition tracks which of its
records have finished; the committed offset is one past the lowest record
still running or waiting, so a slow record holds the commit back and no
record is skipped. Offsets are committed every `commit_interval_ms`, and
before a partition moves to another member or the server stops.

So delivery is **at least once**: after a crash, or a partition moving, the
records since the last commit run again. Making their effects safe to repeat
is the plan's job; [Batch mode](batch.md#making-effects-safe-to-repeat) shows
how, with the record's partition and offset from `cx.env().kafka`. Forkline
has no exactly-once delivery and no Kafka transactions.

## Backpressure

A partition with `max_in_flight` records fetched and not finished is paused:
the consumer stops fetching it until it is down to half. Kafka records are
never refused: admission control's limits apply to listeners, and a full
server pauses its partitions instead.

So a partition's memory is about `max_in_flight` records, plus what
librdkafka was fetching when the partition paused: one fetch, up to 1 MiB
by default (`fetch.message.max.bytes` in `client`). `max_in_flight` counts
records, not bytes, so lower it for large records: at 1 MB a record, 256
in flight is 256 MB a partition.

## Failures and dead letters

A failed run (an error reply, a timeout, a panic) is tried again, up to
`retry.attempts` tries in all, with a pause that starts at
`retry.backoff_ms` and doubles up to `retry.max_backoff_ms`. Retrying holds
the record's place, which is what keeps the order. A `bad_request` failure,
a record the decode node can't read, fails the same way every time, so it
isn't retried.

After the last attempt:

- **With `dead_letter`**, the record goes to that topic with its key, value
  and headers, plus these headers: `forkline-error-kind`,
  `forkline-error-message` (the failure reply's body), `forkline-plan`,
  `forkline-topic`, `forkline-partition` and `forkline-offset`. Once the
  broker has it, the record counts as done and the partition goes on.
- **Without it**, the partition stops: nothing more of it runs, its offset
  stays at the failed record, `/readyz` answers 503 naming the partition and
  why, and `/admin/sources` shows it `stopped`. The other partitions go on.
  Restarting the server tries the record again.

## Rebalances, reloads and shutdown

- **Rebalance.** The source uses Kafka's cooperative-sticky assignor, so a
  rebalance moves only the partitions that change owner. When a partition is
  taken away, its task stops taking records, its runs get up to the
  `[shutdown]` drain timeout to finish (the rest are cancelled, and their
  records go to the new owner), and its offset is committed before the
  partition moves.
- **Reload.** A reload changes the plans the next records run. A plan a
  source routes to must stay, and stay served. `[[kafka]]` itself is read at
  startup.
- **Shutdown.** Every partition is paused and drained as above, the offsets
  are committed, and the member leaves the group.

## Watching it

The `forkline_kafka_*` [metrics](../appendix/metrics.md#kafka-with-the-kafka-source)
count records by outcome, retries, dead letters, commits and rebalances, and
show each partition's lag. Plan and node metrics work as for HTTP. `GET
/admin/sources` lists each source's partitions, with their state (`running`,
`paused` or `stopped`), committed offset, records in flight, lag, and the
bytes librdkafka has fetched ahead and the lane hasn't taken yet
(`prefetched_bytes`).

## If you know Spring Cloud Stream

| Spring Cloud Stream, Spring Kafka | Forkline |
| --- | --- |
| A binding's `destination` and `group` | `routes` and `group` in `[[kafka]]` |
| The `Function` or `Consumer` bean | The plan the topic routes to |
| Container `concurrency` | One task per assigned partition, always; `consumers` for more members per process, rarely needed |
| `DefaultErrorHandler` with an `ExponentialBackOff` | `retry` |
| `DeadLetterPublishingRecoverer` | `dead_letter`, with `forkline-error-*` headers |
| `AckMode.RECORD` | Offsets committed once the plan succeeded, every `commit_interval_ms` |
| `max.poll.records`, pausing the container | `max_in_flight`, and the automatic pause |
| `CooperativeStickyAssignor` and a rebalance listener | Always on; a partition drains and commits before it moves |
| `StreamBridge.send`, `KafkaTemplate.send` | A `Publish` node with a `kind = "kafka"` service |
| A batch listener | [Batch mode](batch.md) |

## See also

- [Publishing to Kafka](publishing.md).
- [Shutdown](../server/shutdown.md): the drain timeout.
