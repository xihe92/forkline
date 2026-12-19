# Publishing to Kafka

A plan publishes with a `Publish` node and a `kind = "kafka"` service. It
works in any plan: one an HTTP listener runs, or one a Kafka source runs, to
send its results on to other topics.

> **If you know Spring:** the service is a `KafkaTemplate` (or Spring Cloud
> Stream's `StreamBridge`), and a `Publish` node is one `send` call.

## The producer service

Register the kind in `main` (see
[Consuming from Kafka](consuming.md#adding-the-source)), then name a service
in `services.toml`:

```toml
{{#include ../../snippets/kafka/services.toml:producer}}
```

The service holds `producers` librdkafka producers, each with its own
connections. One producer takes a lock per record, which caps it near 120,000
records a second; a few spread the load. Records with a key always go through
the same producer, so they reach the broker in order; records without a key
are spread round robin. `client` passes librdkafka settings through as they
are; the defaults are `acks = "all"` and `enable.idempotence = "true"`. Every
key is in the [services reference](../appendix/plans-services-toml.md#kind--kafka).

## The `Publish` module

```toml
publish = { module = "Publish", config = { service = "events", topic = "receipts" } }
```

`Publish` reads `value` (a `Bytes`), and `key` and `headers` if they are
there, and sends them to `topic`. To send other keys, rename them:
`rename = { value = "receipt" }`. To send to several topics, fork to several
`Publish` nodes; to choose one, branch.

By default `Publish` waits for the broker's acknowledgement, so the node
fails if the record can't be sent, and a Kafka source commits the record it
is running only once what it published is safe. With `wait = false` it
returns once librdkafka has queued the record.

Register it, and `Ack` for plans whose reply nobody reads:

```rust
.module::<forkline_kafka::Publish>("Publish")
.encode::<forkline_kafka::Ack>("Ack")
```

## See also

- [Services](../services/services.md).
