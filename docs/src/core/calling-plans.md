# Calling plans

A plan can run another plan as one of its steps. The plan it runs is a
*called* plan: it has no decode, encode or terminal node; it starts with
named keys already in its map, and ends by handing named keys back. Values
go in and out by pointer, never encoded or parsed. Two node kinds run called
plans: `call` runs one once, and `for_each` runs one per element of a list
and collects the results.

> **If you know Spring:** a served plan is a controller method; a called
> plan is a `@Service` method with typed parameters and a return value. A
> `call` node is a method call, and a `for_each` node is
> `items.stream().map(this::priceItem).toList()`, with a limit on how many
> run at once. The types are checked when the plans load, as a compiler
> checks a call.

## A called plan

```toml
{{#include ../../snippets/plans.toml:calling}}
```

```rust
{{#include ../../snippets/src/lib.rs:calling}}
```

A plan without a `terminal` is a called plan. It lists:

- `inputs`: keys the caller sets before the plan's first node runs. Nothing
  in the plan may change them.
- `outputs`: keys handed back to the caller when the plan ends. Each must be
  engraved on every path to the end.

Its `root` can be any node: `price_item` starts at a module, `price_cart` at
a `for_each` node. The keys' types come from the modules' contracts, as
everywhere else: `item` is an `Item` because `LinePrice` reads it as one. A
listener can't serve a called plan, and a called plan can't be called from a
module with `cx.execute_plan`.

## `call`

```toml
price = { call = "price_cart", inputs = { order = "order" }, outputs = { price_cents = "price_cents" } }
```

`call` runs the plan once. In `inputs` and `outputs`, the left side is the
called plan's key and the right side the caller's, so a caller can rename:
`outputs = { price_cents = "subtotal" }`. Every input of the called plan
must be passed; outputs the caller doesn't list are dropped.

For the plan checks, a `call` node reads every key it passes and engraves
every key it receives, so every rule in [Plans](plans.md) applies to it as to
a module with that contract.

## `for_each`

```toml
each = { for_each = "items", as = "item", plan = "price_item",
         inputs = { discount_percent = "discount_percent" },
         outputs = { line_cents = "lines" }, concurrency = 4 }
```

`for_each` runs `plan` once per element of the list `items`:

- **The element** goes to the called plan's input named by `as`. The list's
  type must be `Vec<T>`, where `T` is that input's type: `items` is a
  `Vec<Item>` because `item` is an `Item`.
- **`inputs`** go to every run alike.
- **`outputs`** are collected into lists in input order, whatever order the
  runs finish in: `line_cents` is a `u64`, so `lines` is a `Vec<u64>`.
- **`concurrency`** is how many runs may go at once (default 1, one after
  another). With `spawn = true` the runs go on Tokio's worker threads
  instead of the request's task, for CPU-heavy plans.
- An empty list runs nothing, and the outputs are empty lists.

Each run gets a copy of its element: a `Vec<Item>` clones each `Item` into
its run. Keep a `Vec<Arc<Item>>` to make that a pointer copy.

### When a run fails

With `on_error = "fail"`, the default, the first failed run fails the node,
and the runs still going are cancelled. With `on_error = "collect"`, a
failed element is left out of the outputs and listed under the key named by
`failed`, in input order:

```toml
each = { for_each = "items", as = "item", plan = "price_item",
         outputs = { line_cents = "lines" }, on_error = "collect", failed = "unpriced" }
```

`unpriced` is a `Vec<ElementFailure>`, each with the element's `index` in
the input list, and the failure's `kind` and `message`. A later module can
read both lists and decide what to do.

## What is checked when the plans load

On top of the checks every plan passes (see
[Plan checks by example](plan-checks.md#called-plans) for called plans):

| Rule | Rejected, for example |
| --- | --- |
| A called plan has no decode, encode or terminal node; a served plan has no `inputs` or `outputs` | `price_item`, node `line`: a called plan has no encode node |
| Every key a node needs is an input, or engraved before it on every path | `price_item`, node `line`: reads `coupon`, but nothing on the way writes it |
| Nothing in a called plan changes an input | node `round`: writes `item`, an input of this plan |
| Every output is engraved on every path to the end, and paths that run together meet before it | output `line_cents` may be missing at the end: when `stock` picks `backorder`, ... |
| The caller's keys have the called plan's types | input `order` is `Order` in `price_cart`, but `order` is `String` here |
| A `for_each` list is a `Vec` of the element's type | `discount_percent` is `u64` here, not a list of `Item` |
| Every input is passed, and every name exists | `price_item` needs input `discount_percent`; pass it in `inputs` |
| Calls form no cycle, and name called plans | the calls form a cycle: `a` calls `b` calls `a` |
| A listener routes only to served plans | route `/price` names plan `price_item`, a called plan |

Called plans are compiled before the plans that call them, so each caller
sees the types of what it calls.

## Deadlines, cancellation and errors

- **Deadline.** Each run's deadline is the earlier of the called plan's
  `time_budget_ms`, counted from when the run starts, and the caller's
  deadline.
- **Cancellation.** Cancelling the caller, or its path, cancels every run.
- **Errors.** A called plan has no terminal: a failure fails the `call` or
  `for_each` node with the same kind, and a message naming the called plan
  and its node (and the element, for a `for_each`), such as
  `` element 1: `price_item` node `line`: no price ``. The caller's terminal
  answers, as for any failed node.
- **Tracing and metrics.** Each run is a child span named `call`. The node
  has its metrics like any node, and each run is also counted under the
  called plan's name in `forkline_requests_total` and
  `forkline_request_duration_seconds`.

## Testing a called plan

`forkline_testkit::run_called_plan` runs a called plan from typed inputs and
reads its outputs by key, without a decode or encode node:

```rust
{{#include ../../snippets/tests/plans.rs:called}}
```

`Engine::call_with` does the same with values as `Arc<dyn Any>`.

## Choosing a plan at run time

When the plan to run is only known at run time, a module can run a served
plan inline with `cx.execute_plan` and use its reply:

```rust
{{#include ../../snippets/src/lib.rs:subplan}}
```

```toml
{{#include ../../snippets/plans.toml:price}}
```

`execute_plan(plan, body)` runs `plan` from its decode node with `body` as the
request body and returns its `Reply`. The subplan shares the caller's request
id, environment, services and snapshot; its deadline is the earlier of its
own `time_budget_ms` and the caller's; cancelling the caller cancels it; its
span is a child of the caller's.

A failure inside the subplan runs the subplan's own terminal node, and that
error reply comes back as `Ok(reply)` with an error status, so the caller can
inspect it. `reply.into_result()` turns it into an `Err`, as in the example
above. `execute_plan` returns `Err` when the plan doesn't exist, when it is a
called plan, or when calls nest more than 8 levels deep.

Prefer `call` and `for_each` when the plan is known when the plans are
written: they skip encoding and parsing, and the plan checks see their keys
and types.

## See also

- [Plan checks by example](plan-checks.md#called-plans).
- [Modules](modules.md): the request context.
- [Errors and deadlines](errors.md).
