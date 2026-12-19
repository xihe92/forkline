# Batch mode

In batch mode, a route runs its plan once per batch of records instead of
once per record. Use it to aggregate: count a batch's clicks per ad, then
write one increment per ad instead of one write per click.

> **If you know Spring:** this is a batch listener, which takes a
> `List<ConsumerRecord>`. Where Spring needs `BatchListenerFailedException`
> to say which record failed, here the plan handles records one by one with
> `for_each` and decides what to do with the ones that failed.

## A batch route and its plan

```toml
{{#include ../../snippets/kafka/server.toml:batch}}
```

The plan is a [called plan](../core/calling-plans.md) whose one input is
`records`, a `Vec<forkline_kafka::KafkaRecord>`. Each `KafkaRecord` carries
its value, key, headers, topic, partition, offset and timestamp. The plan has
no decode or encode node; it may have outputs, which the source ignores.

```toml
{{#include ../../snippets/kafka/plans.toml:batch}}
```

`for_each` runs `parse_click` once per record, up to 8 at once, and collects
each run's `ad` into `ads`, in record order. With `on_error = "collect"`, a
record `parse_click` can't read is left out and listed in `unreadable`, and
the batch goes on. Then `count` makes one write for the whole batch:

```rust
{{#include ../../snippets/src/kafka.rs:batch}}
```

A plan that doesn't need records one by one reads `records` directly.

## How a batch forms

- A partition's records gather until there are `max_records` of them, or
  `max_wait_ms` has passed since the first; then the plan runs with them.
- A batch never mixes partitions. With `ordering = "key"`, it never mixes
  keys that go to different sub-lanes.
- With `ordering = "partition"` (the default) or `"key"`, one batch of a
  lane runs at a time, so batches keep offset order. With `"none"`, several
  batches of a partition may run at once.
- A partition may hold at least `max_records` records unfinished, whatever
  `max_in_flight` says, so a batch can fill.
- The plan's `time_budget_ms` is the deadline for the whole batch.
- When the run succeeds, every record of the batch is done, and the next
  commit moves past the batch's last record.

## Failures

A failed run is retried whole, with the same `retry` settings as record
mode. After the last attempt, every record of the batch goes to the
dead-letter topic, each with the `forkline-error-*` headers, or the
partition stops.

There is no committing part of a batch. A batch that ran halfway and failed
runs again from its first record, so whatever the first try already did is
done again.

## Making effects safe to repeat

Delivery is at least once, in record mode and batch mode alike: after a
crash, a rebalance or a retried batch, records run again. Forkline commits a
record's offset only once its plan succeeded; making the plan's effects safe
to repeat is the plan's job. Three ways, from most to least general:

**Keep the offsets with the data.** In the same transaction as the write,
keep the next offset to process per partition, and skip the records before
it. Kafka's committed offset is never ahead of the database's, so after a
crash the records replayed are exactly the ones the module skips:

```sql
BEGIN;
SELECT next_offset FROM kafka_offsets
 WHERE grp = $1 AND topic = $2 AND part = $3 FOR UPDATE;
-- the module counts only records whose offset >= next_offset
UPDATE ads SET clicks = clicks + $n WHERE id = $ad;      -- once per ad
UPDATE kafka_offsets SET next_offset = $last + 1
 WHERE grp = $1 AND topic = $2 AND part = $3;
COMMIT;
```

Each `KafkaRecord` has its `partition` and `offset`; in record mode,
`cx.env().kafka` has them.

**Event ids with a unique constraint.** When each record carries an id,
insert it with the effect, and let the constraint turn a repeat into a no-op.

**Writes that are the same however often they run.** Setting a value
(`UPDATE ... SET status = 'shipped'`) is safe to repeat; adding to one is
not.

## Watching it

Besides the source's [metrics](../appendix/metrics.md#kafka-with-the-kafka-source),
`forkline_kafka_batch_records` shows the batch sizes and
`forkline_kafka_batch_duration_seconds` how long each batch's run takes.

## See also

- [Consuming from Kafka](consuming.md).
- [Calling plans](../core/calling-plans.md): called plans and `for_each`.
