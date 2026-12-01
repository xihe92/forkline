# Branching and forking

A plan can split a request into paths in three ways. A **fork** runs all of a
node's children at the same time. A **branch** runs one child, chosen per
request. A **multibranch** runs any set of its children, chosen per request.
Paths come back together at a **join**.

> **If you know Spring:** a fork is `Mono.zip` over several calls; a branch is
> the `if` in a handler that decides which service to call; a join is the
> function you pass to `zip` to combine the results. In Forkline the shape is
> in the plan and the decisions are small modules.

## Forks

Any node that isn't a branch and has two or more children is a fork. Its
children start together, each with its own copy of the request map, and run
concurrently on the request's task: while one path waits for a backend, the
others make progress.

In this plan, `decode` forks: pricing and notification run at the same time.

```toml
{{#include ../../snippets/plans.toml:notify}}
```

![The notify plan: decode forks into price and the channels multibranch; channels picks email, sms or both, which meet at the receipts join; receipts and price meet at collect, then encode](../images/plans/notify.svg)

### When to set `spawn = true`

By default a fork's paths share the request's one Tokio task. Only one of them
runs at any instant, and they take turns at each `.await`: while one path
waits for a backend, the next runs. Their waits overlap, so two 50 ms backend
calls take about 50 ms, not 100. For paths that mostly wait, that is all the
concurrency there is to gain.

`spawn = true` on the fork node runs each path as its own Tokio task, so the
paths can compute on several cores at the same moment:

```toml
score = { module = "Features", spawn = true }   # score forks into CPU-heavy paths
```

Set it when **each path does real CPU work between its `.await`s**, about
50 µs or more: scoring, transforming a large document, compressing. Leave it
off otherwise:

- **Paths that mostly wait gain nothing.** Their waits already overlap.
- **Paths that do little work lose.** Each spawned path costs a task, a trip
  through the scheduler and a wake-up from another thread: about 1 to 3 µs
  more per request, and 10% to 30% less peak throughput in the benchmark.
- **It doesn't add throughput.** The work is the same; it is only spread over
  more cores. A request finishes sooner while some cores are free, which is
  what you want at normal load. On a server whose cores are all busy, there
  is nothing to spread onto.

In the `spawn` benchmark (4 worker threads), forking into 4 paths of 500 µs
CPU each took 2.0 ms per request without `spawn` and 0.52 ms with it, and
still 0.54 ms at p99 under 70% load. Four paths that did nothing went from
2.3 µs to 5.6 µs. The full table is in [Performance](../testing/performance.md#spawned-paths).

`spawn` spreads paths over the worker threads, but they remain worker
threads: the rule for [blocking work](blocking.md) still applies. A single
step that computes for more than about a millisecond without an `.await`
belongs on a thread pool, with or without `spawn`.

`spawn` also works on a [multibranch](#multibranches), a fork whose paths are
chosen per request: each chosen path gets its own task. A branch runs one
path, so the plan rejects `spawn` there.

#### What `spawn` changes, and what it doesn't

The result is the same: the same nodes run, each once; the join sees the
same paths and merges them by the same rules; failures, deadlines and the
reply are the same. The engine's property tests check this on hundreds of
random plans, with and without `spawn`, on a single thread and on four.

What differs is timing, in three ways:

- **Arrival order.** Paths reach a join in the order they finish, with or
  without `spawn`, so a join must not depend on that order (the `Receipts`
  join sorts). With `spawn` the order can change from one request to the
  next. A "first answer wins" join can pick a different winner.
- **Stopping.** When a request fails, passes its deadline, or a join returns
  `Done`, the engine cancels the other paths. A path that isn't running stops
  at once. A spawned path that is running at that moment, on another thread,
  stops at its next `.await`: the code it is in the middle of runs to that
  point. Without `spawn`, no other path is running at that moment.
- **Overlap.** The code of sibling paths can run at the same instant. Rust
  stops two threads from changing the same data unsafely, but a module that
  keeps its own state (a cache behind a `Mutex`, say) sees its calls in a
  different interleaving: two paths can both miss the cache and both compute.

## Branches

A branch module looks at the map and returns the label of the one child to
run. The plan gives each outgoing link a label:

```toml
links = [
  "decode -> route",
  "route -> standard : standard",
  "route -> express : express",
  "standard -> encode", "express -> encode",
]
```

The condition lives in the module:

```rust
{{#include ../../snippets/src/lib.rs:branch}}
```

Returning an error, as `ByFlag` does for an unknown flag, fails the request
like any module error. Returning a label the plan doesn't have fails the
request too, with a message listing the labels the plan does have.

Each child of a branch sees only its own path, so a key written on the
`standard` path is not available on the `express` path. The load-time data
check follows this: a node after a branch may only rely on keys written on
every arm that reaches it.

The arms of a branch can meet at an ordinary node, here `encode`, with no
join: only one arm runs, so only one path arrives, and it goes on with its
own map. The plan check allows this wherever it can prove that no two of a
node's incoming links can carry a path in the same request: the nearest node
both pass through is a branch, and they come through different arms of it.
Anything inside an arm, a fork with its own join included, has met again by
then.

Where two paths can arrive, a join must merge them, and the plan is rejected
otherwise, naming both paths. That is after a fork, after a multibranch, or
after a branch arm that forks and sends both paths on. A join after a plain
branch still works, but it costs something: the engine keeps the map from
before the branch for the join to merge against, so the arm's first
`key_mut()` on a value copies it instead of changing it in place.

## Multibranches

A multibranch returns any number of labels, including none, and the chosen
children run concurrently, like a fork's:

```rust
{{#include ../../snippets/src/lib.rs:multibranch}}
```

Each notification path runs the same `Notify` module, and each writes the same
key, `receipt`. On its own that would be a conflict at the join; the join
below folds the receipts into one list and removes `receipt`, so adding a
channel is a line in the plan.

## Joins

A join's `on_path` is called once for each path that reaches it, one at a
time, in the order the paths finish, and before the paths are merged. It gets
two views of the map:

- `path`, read only: the arriving path's map;
- `merged`: the map where the paths parted, plus whatever this join has
  written into it. The paths' own values are not in it yet; the engine merges
  them after the last call, and the node after the join sees the result.

So a key the join needs (`read key: T`) must be in every path's map and in
the map where the paths parted, which in practice means engraved before the
fork; the plan checks report it otherwise. A join that combines what the paths
bring reads each from `path`, as an `Option`, and writes the result into
`merged`.

A `Join` waits for every path that can arrive. A join that may continue
sooner, on the first answer or the first few, implements `PartialJoin`
instead, registered with `partial_join`: its `on_path` returns
`JoinStep::Wait` to wait for more paths, or `JoinStep::Done` to continue at
once. It needs at least one path: `on_path` only runs when one arrives, so
the earliest a partial join continues is on the first.

The plan checks know which joins are partial, from the trait: after one, a
key counts as there only if every incoming path brings it, since the join may
continue without some of them. A plain `Join` has no `JoinStep` to return,
so it can't stop early by mistake. `Done` cancels the paths that lead only to
this join; a path that also goes somewhere else goes on, and if it reaches
the join later it is discarded.

```rust
{{#include ../../snippets/src/lib.rs:join}}
```

`receipts_or_default()` hands the join the list to add to, creating it empty
on the first path, so the join changes it in place instead of copying it out
and back. `cloned()` copies each receipt into the list: the path's map still
owns its own value. `Receipts` sorts the list because paths arrive in
whatever order they finish.

The arms write `receipt` tentatively: they can run together, so neither may
engrave it. The join declares it `erased`: it reads each path's receipt, then
removes the key from the result. Without the removal, the merge would see
`receipt` changed on two paths, with two values, and report a conflict; with
it, the join has changed `receipt` too, and a key the join changed keeps the
join's value, here none. The join engraves `receipts`: it is the only node
that writes it, so the encoder can rely on it.
The join continues when no running path can still reach it. A join that no
path reaches doesn't run at all: when `channels` chooses nothing, `receipts`
never runs and that path ends there, and `collect` merges `price`'s path
alone.

After the last call, the engine merges the paths with the rules in
[The request map](request-map.md#values-at-a-fork). Here `receipts` and
`receipt` were changed by the join, so the join's values win: the list, and
no `receipt`. `price_cents` was written on one path, so it carries through.

## Detached paths

A path that can't reach the encode node, such as a node with no children that
records an audit entry, is detached. It runs with the rest of the request, but
the reply doesn't wait for it: when the encode node runs, the reply goes out and
detached paths continue on a separate task until they finish or the request's
deadline passes. Their failures are logged, not returned to the caller. At
shutdown, the server gives them what is left of the drain timeout.

When a node on a detached path fails, its path ends there. A join the failed
path could have reached doesn't run, and neither do the nodes after that
join: they would otherwise run without the keys the failed path was going to
bring. Detached paths that can't reach that join carry on.

## See also

- [The request map](request-map.md): copies at a fork and merge rules.
- [Plans](plans.md): link syntax and load-time checks.
- [Testing modules](../testing/modules.md): test a join with the merge rules.
