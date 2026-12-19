# Plan checks by example

[Plans](plans.md#what-is-checked-when-a-plan-loads) lists every check a plan
must pass when it loads. Most are simple: a link names a node that doesn't
exist, a module isn't registered. This page shows the others: where paths
can meet, how often a key can be engraved, and what a node can rely on
reading. Each is shown with a small plan, drawn the way `graph` draws it,
and what the checks report when it loads.

The plans are in `docs/snippets/checks.toml`. A test loads each one and
fails if the result or the drawing on this page is out of date.

The modules only declare keys; the checks never look at what a module does.
Each box shows the node's name and, under it, its module:

| Module | Kind | Declares |
| --- | --- | --- |
| `Start` | decode | nothing |
| `Step` | module | nothing |
| `WritePrice` | module | `engraved price` |
| `DraftPrice` | module | `tentative price` |
| `ErasePrice` | module | `erased price` |
| `ReadPrice` | module | `read price: i64` (needs it) |
| `Pick` | branch | nothing |
| `PickSome` | multibranch | nothing |
| `Merge` | join | nothing |
| `FirstToArrive` | partial join | nothing |
| `MergeReadingPrice` | join | `read price: i64` (needs it) |
| `SettlePrice` | join | `engraved price` |
| `Answer` | encode | nothing |
| `Fail` | terminal | nothing |

> **If you know Spring:** these checks are like the compiler's "variable
> might not have been initialized" and "cannot assign a value to final
> variable" errors, applied to every route a request can take through the
> plan. They run at startup, before any request.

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

## Engraving a key once

An engraved key is written once. No node may write or erase it after the
engraving, or write it on a path that runs alongside the engraving and meets
it at a join. Before the engraving, the key may be written, changed and
erased tentatively, as often as needed.

### Erasing it after the engraving

![The erased_after plan: set engraves price, clear erases it, total reads it](../images/checks/erased_after.svg)

```text
{{#include ../../snippets/checks/erased_after.txt}}
```

### Two paths that both write it, and meet

![The two_engravings plan: decode forks into list and deal, which both engrave price; they meet at merge, then total reads price](../images/checks/two_engravings.svg)

```text
{{#include ../../snippets/checks/two_engravings.txt}}
```

The two values would meet at `merge`, and only one could stay. Erasing it
on one path is no different:

![The fork_erases plan: decode forks into list, which engraves price, and clear, which erases it; they meet at merge, then total reads price](../images/checks/fork_erases.svg)

```text
{{#include ../../snippets/checks/fork_erases.txt}}
```

### One engraving that reaches the join along two routes

![The one_write_two_routes plan: decode forks into price and stock; price engraves price and forks into tax and fee; tax, fee and stock meet at merge; total reads price](../images/checks/one_write_two_routes.svg)

```text
{{#include ../../snippets/checks/one_write_two_routes.txt}}
```

`tax` and `fee` carry the value `price` engraved. It is one write.

### Tentative writes before the engraving

![The tentative_first plan: draft writes price tentatively, clear erases it, redraft writes it again, set engraves it, total reads it](../images/checks/tentative_first.svg)

```text
{{#include ../../snippets/checks/tentative_first.txt}}
```

Until `set` engraves it, nothing can rely on `price`. After, everything can.

### A join that settles what its paths wrote

![The join_settles plan: decode forks into list and deal, which write price tentatively; they meet at settle, a join that engraves price; total reads it](../images/checks/join_settles.svg)

```text
{{#include ../../snippets/checks/join_settles.txt}}
```

Both paths write `price` tentatively, so they may. The join engraves the
value it settles on, and a key the join writes keeps the join's value. After
`settle`, `price` is there for good.

### A value that goes round the engraving

![The goes_round plan: decode forks into draft and settle; draft writes price tentatively and links both to settle, which engraves it, and to merge; settle links to merge; total reads price](../images/checks/goes_round.svg)

```text
{{#include ../../snippets/checks/goes_round.txt}}
```

`draft` writes before `settle` engraves, which alone would be fine. But
`draft`'s value also goes straight to `merge`, where it meets the engraved
one, and only one could stay. A value written before the paths part, at or
before the join's owner, is no change where they meet, and is fine.

The value can also go round through a join after the engraving, when that
join may continue without the engraving's path: a partial join done before
that path arrives, or a join after a branch that sent it elsewhere. A join
that waits for the engraving's path takes the engraved value, and nothing
goes round it.

## Reading a key

A key a node needs (`read price: i64`) must be in the map whenever the node
runs, whatever its branches and multibranches choose. Only an engraving
makes a key sure to be there. A key read as an `Option` may be absent, and
isn't checked.

### After a branch, whichever arm runs

![The one_arm_writes plan: route picks standard, which engraves price, or express, which doesn't; both link to total, which reads price](../images/checks/one_arm_writes.svg)

```text
{{#include ../../snippets/checks/one_arm_writes.txt}}
```

The message names the choice that leaves the key missing.

### After a fork, one path engraving the key is enough

![The fork_writes plan: decode forks into price, which engraves price, and stock; they meet at merge, then total reads price](../images/checks/fork_writes.svg)

```text
{{#include ../../snippets/checks/fork_writes.txt}}
```

Every path runs, and the join keeps the value a path engraved, so `total`
finds `price`.

### Unless the path that engraves it may stop first

![The writer_may_stop plan: decode forks into price and stock; after price, the branch check picks ok, which leads to merge, or audit, which ends; stock leads to merge; total reads price](../images/checks/writer_may_stop.svg)

```text
{{#include ../../snippets/checks/writer_may_stop.txt}}
```

When `check` picks `audit`, the path that engraved `price` never reaches
`merge`, and `merge` continues with `stock`'s path alone.

### After a multibranch, whichever arms run

![The multibranch plan: offers picks any of coupon, which engraves price, and points, which doesn't; they meet at merge; total reads price](../images/checks/multibranch.svg)

```text
{{#include ../../snippets/checks/multibranch.txt}}
```

The key must be there with each arm alone and with every set of arms. When
no arm runs, `merge` doesn't run, and neither does `total`, so that choice
needs nothing.

### After a partial join

![The partial_join plan: decode forks into price, which engraves price, and stock; they meet at first, a partial join; total reads price](../images/checks/partial_join.svg)

```text
{{#include ../../snippets/checks/partial_join.txt}}
```

A partial join may continue before every path arrives, so the key must come
on every incoming link. With `Merge` as `first`'s module, the plan is
accepted, like `fork_writes`.

### A join's own reads

![The join_reads plan: decode forks into price, which engraves price, and stock; they meet at merge, which reads price](../images/checks/join_reads.svg)

```text
{{#include ../../snippets/checks/join_reads.txt}}
```

A join's `on_path` runs before the merge, once for each path, so a key it
needs must be on every incoming link and where the paths parted. Read it as
an `Option`, or in a node after the join.

### When the arm a branch chose matters later

![The each_choice plan: decode forks into route and first; route picks standard, which engraves price and leads to first, or express, which engraves price and leads to second; first leads to second; total reads price](../images/checks/each_choice.svg)

```text
{{#include ../../snippets/checks/each_choice.txt}}
```

`standard` and `express` both engrave `price`, which is fine: they are arms
of one branch, and only one runs. Looked at one node at a time, neither link
into `second` is sure to bring `price`: `first` lacks it when `route` picks
`express`, and `express` doesn't run when `route` picks `standard`. So the
read at `total` is tried again with each choice of `route`:

- `standard`: `first` merges `decode`'s path with `standard`'s, which
  engraved `price`; `express` doesn't run, so `second` gets only `first`'s
  path.
- `express`: `first` gets only `decode`'s path; `second` merges it with
  `express`'s, which engraved `price`.

`price` is there either way, so the plan is accepted. The check tries up to
the plan's `choice_cases` combinations of choices (1,024 by default) and
rejects the read past that. A write that looks able to meet an engraving is
tried the same way before it is rejected.

## Called plans

A called plan (see [Calling plans](calling-plans.md)) starts with its
`inputs` in the map and ends by handing its `outputs` back. The same checks
apply, with three more: the inputs count as there before the root runs,
nothing may change them, and the plan's end is checked like a node that
every leaf links to and that reads every output.

### Inputs are there from the start

![The called_reads_input plan: one node, check, which reads price](../images/checks/called_reads_input.svg)

```text
{{#include ../../snippets/checks/called_reads_input.txt}}
```

`price` is an input, so `check` may read it although nothing in the plan
writes it.

### Nothing may change an input

![The called_writes_input plan: round writes price tentatively, then check reads it](../images/checks/called_writes_input.svg)

```text
{{#include ../../snippets/checks/called_writes_input.txt}}
```

The caller passed `price` and keeps its own copy of the value; a plan that
changed it would hand back something the caller never sees. Engrave a new
key, and make it an output.

### Each output on every path to the end

![The called_output_missing plan: route picks standard, which engraves price, or express, which doesn't](../images/checks/called_output_missing.svg)

```text
{{#include ../../snippets/checks/called_output_missing.txt}}
```

The end works like a node reading `price`: whichever arm `route` picks must
engrave it.

### One end per call

![The called_two_ends plan: start forks into price, which engraves price, and audit; both are leaves](../images/checks/called_two_ends.svg)

```text
{{#include ../../snippets/checks/called_two_ends.txt}}
```

Both paths of the fork run, and each ends the plan. A called plan ends once,
with one map, so the paths must meet at a join first, the same rule as for
two paths reaching an ordinary node. The second message follows from it:
the path through `audit` doesn't bring `price`.

## Warnings

A warning doesn't reject the plan. It is logged when the plan loads and
printed by `check`.

### A branch arm that can't reach the reply

![The dead_end_arm plan: route picks accept, which leads to encode, or refuse, which ends there](../images/checks/dead_end_arm.svg)

```text
{{#include ../../snippets/checks/dead_end_arm.txt}}
```

Every request for which `route` picks `refuse` fails with `no running path
can reach the encode node`. To refuse a request, return an error from the
branch module instead: the terminal node then answers it.

## See also

- [Plans](plans.md#what-is-checked-when-a-plan-loads): every check, listed.
- [The request map](request-map.md): the access words, and the merge rules
  these checks follow.
- [Branching and forking](branching.md): forks, branches, multibranches and
  joins.
- [Calling plans](calling-plans.md): called plans, `call` and `for_each`.
