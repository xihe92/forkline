# plans.toml and services.toml reference

Both files are reloaded together while the server runs (see
[Hot reload](../server/reload.md)). Unknown keys are rejected, except inside a
node's `config` table, which belongs to the module.

## plans.toml

```toml
{{#include ../../snippets/plans.toml:quote}}
```

### `[plans.<name>]`

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `root` | string | required | Node every run starts at; in a served plan, it runs a decode module |
| `terminal` | string | none | Node that answers when a served plan fails; runs a terminal module. A plan without one is a called plan (see [Calling plans](../core/calling-plans.md)) |
| `inputs` | list of strings | `[]` | A called plan's keys, set by the caller before its first node runs |
| `outputs` | list of strings | `[]` | A called plan's keys, handed back to the caller; each engraved on every path to the end |
| `time_budget_ms` | integer | `1000` | Time a request may take, from when it was received |
| `on_conflict` | `"error"` or `"drop"` | `"error"` | What a join does with a key several paths changed that it didn't write |
| `choice_cases` | integer | `1024` | Most combinations of branch choices the data check tries for one read it can't settle at once; `0` tries none (see [What is checked](../core/plans.md#what-is-checked-when-a-plan-loads)) |
| `links` | list of strings | `[]` | `"from -> to"`, or `"from -> to : label"` out of a branch |
| `nodes` | table | required | Nodes by name |

### `[plans.<name>.nodes]`, one entry per node

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `module` | string | one of three | Name the module was registered under |
| `call` | string | one of three | A called plan to run once (see [Calling plans](../core/calling-plans.md)) |
| `for_each` | string | one of three | A list key: run `plan` once per element |
| `plan` | string | required with `for_each` | The called plan to run per element |
| `as` | string | required with `for_each` | The called plan's input that receives each element |
| `inputs` | table | `{}` | `call` and `for_each`: `{ called_key = "caller_key" }`, the called plan's inputs; a `for_each` passes the same value to every run |
| `outputs` | table | `{}` | `call` and `for_each`: `{ called_key = "caller_key" }`, the called plan's outputs; a `for_each` collects them into lists, in input order |
| `concurrency` | integer | `1` | `for_each`: runs that may go at once |
| `on_error` | `"fail"` or `"collect"` | `"fail"` | `for_each`: what a failed run does: fail the node, or leave the element out and list it under `failed` |
| `failed` | string | required with `"collect"` | `for_each`: the key listing the failed elements as `ElementFailure { index, kind, message }` |
| `config` | table | none | A module's settings, parsed into its `Config` type |
| `rename` | table | `{}` | A module's `{ local_key = "plan_key" }` for this node |
| `spawn` | boolean | `false` | On a fork or multibranch: run each path on its own task. On a `for_each`: run each run on its own task |

The checks a plan must pass are listed in
[Plans](../core/plans.md#what-is-checked-when-a-plan-loads).

## services.toml

```toml
{{#include ../../snippets/reference/services.toml}}
```

### Every service

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `kind` | string | required | `http`, `grpc`, or a kind registered in code |
| `timeout_ms` | integer | none | Timeout for each attempt |
| `retries` | integer | `0` | Retries after a retryable failure |
| `retry_budget_percent` | number | `20` | Retries may add at most this share of extra calls |
| `retry_backoff_ms` | integer | `0` | Pause before each retry |
| `concurrency_limit` | integer | none | Calls in flight at once |
| `load_shed` | boolean | `false` | At the limit, fail at once instead of waiting |
| `breaker` | `{ failures, open_ms }` | none | Open after `failures` consecutive failures, for `open_ms` |

### `kind = "http"`

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `url` | string | required | Base URL; request paths are joined onto it |
| `connect_timeout_ms` | integer | none | TCP connect timeout |
| `pool_max_idle_per_host` | integer | reqwest's default | Idle connections kept per host |

### `kind = "kafka"`

Only in a server that registers the kind (see
[Publishing to Kafka](../kafka/publishing.md)).

```toml
{{#include ../../snippets/reference/kafka-services.toml}}
```

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `brokers` | string | required | Bootstrap brokers, `host:port,host:port` |
| `producers` | integer | `4` | Producers records are spread over, each with its own connections |
| `client` | table of strings | `{}` | librdkafka producer settings, passed as they are; defaults `acks = "all"`, `enable.idempotence = "true"` |

### `kind = "grpc"`

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `url` | string | required | Endpoint, such as `http://backend:50051` |
| `connect_timeout_ms` | integer | none | TCP connect timeout |
