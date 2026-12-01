# Plan checks by example

[Plans](plans.md#what-is-checked-when-a-plan-loads) lists every check a plan
must pass when it loads. Most are simple: a link names a node that doesn't
exist, a module isn't registered. This page shows the others: where paths
can meet, and what a node can rely on reading. Each is shown with a small
plan, drawn the way `graph` draws it, and what the checks report when it
loads.

The plans are in `docs/snippets/checks.toml`. A test loads each one and
fails if the result or the drawing on this page is out of date.

The modules only declare keys; the checks never look at what a module does.
Each box shows the node's name and, under it, its module:

| Module | Kind | Declares |
| --- | --- | --- |
| `Start` | decode | nothing |
| `Step` | module | nothing |
| `WritePrice` | module | `out price` |
| `RemovePrice` | module | `unset price` |
| `ReadPrice` | module | `in price` |
| `Pick` | branch | nothing |
| `PickSome` | multibranch | nothing |
| `Merge` | join | nothing |
| `FirstToArrive` | partial join | nothing |
| `MergeReadingPrice` | join | `in price` |
| `Answer` | encode | nothing |
| `Fail` | terminal | nothing |

> **If you know Spring:** these checks are like the compiler's "variable
> might not have been initialized" error, applied to every route a request
> can take through the plan. They run at startup, before any request.

## Where paths meet

A node with two or more incoming links must be a join if two of those links
can carry a path in the same request. Otherwise it can be any module.

### A branch's arms can meet at an ordinary node

![The branch_meets plan: route picks standard or express, both link to eta, an ordinary module](../images/checks/branch_meets.svg)

```text
{{#include ../../snippets/checks/branch_meets.txt}}
```

`route` runs one arm, so one path reaches `eta`.

### A fork's paths must meet at a join

![The fork_meets plan: decode forks into price and stock, which both link to total, an ordinary module](../images/checks/fork_meets.svg)

```text
{{#include ../../snippets/checks/fork_meets.txt}}
```

Both paths run, so both reach `total`, and only a join can merge them.

### Branches inside a branch's arm

![The nested_branches plan: route picks ship or pickup; ship picks carrier or courier, which meet at eta; eta and pickup meet at tail](../images/checks/nested_branches.svg)

```text
{{#include ../../snippets/checks/nested_branches.txt}}
```

`carrier` and `courier` are arms of `ship`, so one path reaches `eta`.
`eta` and `pickup` come through different arms of `route`, so one path
reaches `tail`.

## Reading a key

A key a node declares `in` must be in the map whenever the node runs,
whatever its branches and multibranches choose. A key declared `opt` may be
absent, and isn't checked.

### A node that may remove the key

![The removed plan: set writes price, clear may remove it, total reads it](../images/checks/removed.svg)

```text
{{#include ../../snippets/checks/removed.txt}}
```

`unset` means the node may remove the key, so nothing after it can rely on
it.

### After a branch, whichever arm runs

![The one_arm_writes plan: route picks standard, which writes price, or express, which doesn't; both link to total, which reads price](../images/checks/one_arm_writes.svg)

```text
{{#include ../../snippets/checks/one_arm_writes.txt}}
```

The message names the choice that leaves the key missing.

### After a fork, one path writing the key is enough

![The fork_writes plan: decode forks into price, which writes price, and stock; they meet at merge, then total reads price](../images/checks/fork_writes.svg)

```text
{{#include ../../snippets/checks/fork_writes.txt}}
```

Every path runs, and the join keeps a value any path changed, so `total`
finds `price`. The next three plans change one thing each, and are
rejected.

### Unless another path may remove it

![The fork_removes plan: decode forks into price, which writes price, and clear, which may remove it; they meet at merge, then total reads price](../images/checks/fork_removes.svg)

```text
{{#include ../../snippets/checks/fork_removes.txt}}
```

A removal is a change too, and the join may keep it.

### Unless the path that writes it may stop first

![The writer_may_stop plan: decode forks into price and stock; after price, the branch check picks ok, which leads to merge, or audit, which ends; stock leads to merge; total reads price](../images/checks/writer_may_stop.svg)

```text
{{#include ../../snippets/checks/writer_may_stop.txt}}
```

When `check` picks `audit`, the path that wrote `price` never reaches
`merge`, and `merge` continues with `stock`'s path alone.

### Unless two paths write it, under `on_conflict = "drop"`

![The two_writers_drop plan: decode forks into list and deal, which both write price; they meet at merge, then total reads price](../images/checks/two_writers_drop.svg)

```text
{{#include ../../snippets/checks/two_writers_drop.txt}}
```

When two paths change a key, the join removes it under `"drop"`. Under the
default `"error"` the same plan is accepted: the conflict fails the request,
so `total` never runs without `price`.

### One write that reaches the join along two routes

![The one_write_two_routes plan: decode forks into price and stock; price writes price and forks into tax and fee; tax, fee and stock meet at merge; total reads price](../images/checks/one_write_two_routes.svg)

```text
{{#include ../../snippets/checks/one_write_two_routes.txt}}
```

`tax` and `fee` carry the value `price` wrote. Both bring the same value, so
it counts as one change, and even under `"drop"` it is no conflict.

### After a multibranch, whichever arms run

![The multibranch plan: offers picks any of coupon, which writes price, and points, which doesn't; they meet at merge; total reads price](../images/checks/multibranch.svg)

```text
{{#include ../../snippets/checks/multibranch.txt}}
```

The key must be there with each arm alone and with every set of arms. When
no arm runs, `merge` doesn't run, and neither does `total`, so that choice
needs nothing.

### After a partial join

![The partial_join plan: decode forks into price, which writes price, and stock; they meet at first, a partial join; total reads price](../images/checks/partial_join.svg)

```text
{{#include ../../snippets/checks/partial_join.txt}}
```

A partial join may continue before every path arrives, so the key must come
on every incoming link. With `Merge` as `first`'s module, the plan is
accepted, like `fork_writes`.

### A join's own reads

![The join_reads plan: decode forks into price, which writes price, and stock; they meet at merge, which reads price](../images/checks/join_reads.svg)

```text
{{#include ../../snippets/checks/join_reads.txt}}
```

A join's `on_path` runs before the merge, once for each path, so a key it
reads `in` must be on every incoming link and where the paths parted. Read
it as `opt`, or in a node after the join.

### When the arm a branch chose matters later

![The each_choice plan: decode forks into route and first; route picks standard, which writes price and leads to first, or express, which writes price and leads to second; first leads to second; total reads price](../images/checks/each_choice.svg)

```text
{{#include ../../snippets/checks/each_choice.txt}}
```

Looked at one node at a time, neither link into `second` is sure to bring
`price`: `first` lacks it when `route` picks `express`, and `express` doesn't
run when `route` picks `standard`. So the read at `total` is tried again
with each choice of `route`:

- `standard`: `first` merges `decode`'s path with `standard`'s, which wrote
  `price`; `express` doesn't run, so `second` gets only `first`'s path.
- `express`: `first` gets only `decode`'s path; `second` merges it with
  `express`'s, which wrote `price`.

`price` is there either way, so the plan is accepted. The check tries up to
the plan's `choice_cases` combinations of choices (1,024 by default) and
rejects the read past that.

## Warnings

A warning doesn't reject the plan. It is logged when the plan loads and
printed by `check`.

### A branch arm that can't reach the reply

![The dead_end_arm plan: route picks accept, which leads to encode, or refuse, which ends there](../images/checks/dead_end_arm.svg)

```text
{{#include ../../snippets/checks/dead_end_arm.txt}}
```

Every request for which `route` picks `refuse` fails with `no running path can reach the
encode node`. To refuse a request, return an error from the branch module
instead: the terminal node then answers it.

## See also

- [Plans](plans.md#what-is-checked-when-a-plan-loads): every check, listed.
- [Branching and forking](branching.md): forks, branches, multibranches and
  joins.
- [The request map](request-map.md#values-at-a-fork): the merge rules these
  checks follow.
