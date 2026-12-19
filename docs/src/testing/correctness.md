# How Forkline is tested for correctness

Line coverage says which code ran in a test, not whether the test would have
noticed it doing the wrong thing. Forkline's main guarantees are about plans
of any shape: that paths keep their own maps, that joins merge them by the
documented rules, and that the plan checks reject exactly the plans that can
go wrong. These guarantees are tested by comparing the real code with small,
independent models over hundreds of thousands of generated plans. Then the
tests themselves are tested by breaking the code on purpose.

> **If you know Spring:** think of the generated plans as jqwik or
> junit-quickcheck properties, the models as a reference implementation in
> the test sources, and the deliberate breakage as PIT mutation testing.

## The engine against a model

Two property tests in `crates/forkline-engine/tests` generate plans, run each
one through the engine, and run it through a reference model written from
the rules in [The request map](../core/request-map.md#values-at-a-fork) and
[Branching and forking](../core/branching.md). The model shares no code with
the engine.

- `semantics.rs` builds plans from nested pieces: forks with and without
  `spawn`, detached arms, forks without a join, forks whose paths go straight
  on to an enclosing join, branches with and without a join, multibranches
  that choose any set of arms (none included), joins that write a key, and
  nodes that set, change in place, erase or fail. It runs both conflict
  policies.
- `graphs.rs` draws any directed acyclic graph of steps, branches,
  multibranches and joins, and keeps the ones the plan checks accept. This
  reaches shapes that nesting can't: a join fed by links from different
  depths, a join feeding another join with the same owner, a branch arm that
  also feeds another arm, links that skip levels.

Each plan runs on a single-threaded runtime with a paused clock and on four
worker threads. The test compares whether the request succeeds and the
reply. `graphs.rs` also compares the map every step saw, detached paths
included. Extra leaf steps that only record what they see are added under
most nodes, so a wrong map anywhere shows, not only in the reply.

`guarantees.rs` covers module code the models never generate. For each case it
checks that a node that needs a key finds it at run time: a partial join that
continues before every path arrives, a join that reads keys in `on_path`, a
node that fails on a detached path before a join, and a module or join that
declares a key `engraved` but returns without it. `requirements.rs` checks
that the engine never calls a module without a key it needs, in either of a
join's views.

## The plan checks against brute force

`crates/forkline-plan/tests/rules.rs` generates plan graphs whose nodes
engrave, write tentatively, erase and read two keys, and simulates every way
their branches and multibranches can choose, every set of paths a partial
join can continue with, and every tentative write happening or not. Then it
checks the three plan checks that decide what is allowed:

- **where paths meet:** a node that isn't a join is rejected for having
  incoming links that can both carry a path in one request, exactly when some
  choice really sends two paths to it;
- **written once:** a key is rejected for being engraved and written again,
  or merged with another write, exactly when that happens under some choice,
  and the message names each pair of writes that clashes;
- **the data check:** a read of a key a node needs, accepted by the checks,
  never runs on a missing key under any choice (soundness), and a read they
  reject really can miss its key (precision).

All three are checked on every plan, under both `on_conflict` settings, and
the test fails on any plan rejected needlessly. A second generator draws
larger plans, of up to 16 nodes, with joins fed by three links.

Each plan is checked a second time with some of its steps that engrave or
read one key swapped for `call` nodes into one-node called plans that do the
same. A call counts as reading what it passes and engraving what it
receives, so the verdict must be the same, message for message, as for the
plan with each called plan inlined in its place: the original.

`crates/forkline-plan/tests/compile.rs` also has a named test for each rule
and for each mistake the property test found, so the rules are pinned down
whatever the generator happens to draw.

## Breaking the code on purpose

A test that passes doesn't prove it can fail. So each of these tests was
run against deliberately broken copies of the code it covers, one change at
a time. Each copy had one thing wrong: a merge rule, the dirty-bit
bookkeeping, a copy-on-write, a join's owner, when a join fires, a branch
treated as a fork, a multibranch's arms, an erasure ignored. A copy that still
passes means the test has a blind spot. Then the generator or the checks are
extended until it fails.

| Test | Broken copies | Caught | Not caught |
| --- | --- | --- | --- |
| `semantics.rs` | 11 | 11 | |
| `graphs.rs` | 16 | 14 | 2 that change speed only: always saving a base at a fork, always copying a value before a change |
| `rules.rs` with `compile.rs` | 20 | 20 | |
| `guarantees.rs` and the others, undoing each fix for module code | 7 | 7 | |
| `compile.rs` with `rules.rs`, the data check trying each choice | 9 | 8 | 1 that can't change a verdict: treating a multibranch's picked arms as a branch, when every subset of them is tried anyway |
| `compile.rs` with `rules.rs`, the written-once check and the simpler data check | 14 | 13 | 1 that changes no verdict in 2,000,000 plans: trying only the choices before the two writes, not those between them and the join |
| `compile.rs` with `rules.rs`, following an earlier value round an engraving | 5 | 5 | |

Some broken copies need rare shapes to show. The generators are tuned to
produce them: plans are repaired toward valid shapes, and half of them link
mostly to recent nodes, for long chains and deep nesting. On every push, CI
runs the default counts. The nightly run uses 100 times as many plans for
`rules.rs` (500 times as many of the larger ones), about 70 times as many
for `graphs.rs`, and 50 times as many for `semantics.rs`.

## What these tests have found

- **The merge rule:** when a path changed a key and then forked again, and
  the inner paths went straight on to an outer join, the join counted the one
  change once per path. The request failed with a merge conflict, or under
  `on_conflict = "drop"` lost the key. Paths holding the very same value now
  count as one change.
- **The data check accepted plans that could read a missing key:** a fork
  path that erases the key while another writes it; two fork paths writing
  it under `on_conflict = "drop"`; a conflict dropped inside a fork arm; a
  fork path that writes it but may stop at a branch or multibranch before the
  join. It now follows the merge rules key by key.
- **The data check was too strict** about joins after a multibranch whose
  every arm writes the key (with no arm chosen, the join doesn't run), joins
  fed twice by one write, and joins fed by a branch arm that also feeds
  another arm.
- **Where paths meet:** an ordinary node fed by two arms of a branch nested
  inside another branch's arm was rejected, though only one path can arrive.
- **The data check rejected reads that always find their key**, about 1
  plan in 13,000, where telling needs knowing which arm a branch took past
  where its arms meet. It now tries each combination of choices before such
  a read. Breaking that new code showed it must merge at a join's owner in
  the whole plan, not in what a combination leaves: only 2,000,000 plans
  found that. Since engraved keys are written once, that no longer changes a
  verdict for reads, but it does for the written-once check, where a named
  test now pins it.
- **The written-once check** for engraved keys was wrong twice in its first
  version, and the brute force found both. A write before an engraving can
  still clash with it, when its value also goes round the engraving to a
  join; and whether the two meet must count every route, since the
  engraving may run without the earlier writer's route. Then it was too
  strict, about 1 plan in 400,000: a value written before the paths part is
  no change where they meet, and a branch choice can keep two writes apart
  past where their paths seem to meet. Such a pair is now tried with each
  combination of choices before it is rejected, judged against each join's
  owner in the whole plan, as the engine merges. A nightly run then found a
  third gap: the check assumed every node after the engraving holds the
  engraved value, but a join can continue without the engraving's path (a
  partial join done early, or a branch that sent the path elsewhere), so the
  earlier value goes round through it. The check now follows, node by node,
  whether the earlier value may still be there. That first rejected about 1
  plan in 10,000,000 needlessly: two links into a join can both come from one
  partial join, which passes on one value per request. A flagged pair is now
  also tried with each set of paths a partial join may continue with.
- **The written-once comparison** was per key. With two keys, a plan rightly
  rejected for one pair of writes hid a pair the check missed, so larger
  plans, with more writers, found less. It now compares each pair of writes,
  and the model also has a partial join that engraves and a join that
  erases.
- **The test itself** recognised the checks' errors by their wording, twice.
  Plans rejected with a new message were skipped, soundness check included,
  so a run that found nothing could mean nothing was checked. It now matches
  every message the checks give, and counts the plans and reads it judged.
- **The book** said a join after a multibranch that chose nothing continues
  at once. It doesn't run at all; its path ends there.
- **`interface!`** didn't see `Option<T>` in a type that another macro
  passed in, wrapped in an invisible group: `read key: Option<T>` read as a
  key of type `Option<T>` that must be there.
- **Module code the models didn't produce.** The model tests above only
  generated well-behaved modules, so they couldn't see what other modules
  could do: write into a join's `path` view (now a compile error), return
  `Done` (now only a `PartialJoin` can, and the checks know it), read keys in
  `on_path` before the merge (now checked against what `on_path` sees),
  declare a key `engraved` and not write it (now a module error), or fail on
  a detached path before a join (the join now doesn't run). And `Done` cancelled paths
  that also led elsewhere; now only paths that lead to the join alone. The
  brute-force test now generates early joins and joins that read keys.
- **The nested model** itself was wrong for a fork whose other arms are all
  detached: it took the outer fork as the join's owner. It showed only with
  more cases than CI runs on each push.

## Running them longer

```sh
RULES_CASES=2000000 RULES_WIDE_CASES=1000000 cargo test --release -p forkline-plan --test rules
GRAPH_CASES=100000 cargo test --release -p forkline-engine --test graphs
SEMANTICS_CASES=20000 cargo test --release -p forkline-engine --test semantics
```

A failure prints the smallest plan that shows it, in plan-file form, and
proptest saves it in a `.proptest-regressions` file, so the next run tries it
first.

## What isn't covered this way

- Timeouts, deadlines and cancellation: request deadlines, cancelled paths
  and what `JoinStep::Done` cancels are tested with ordinary tests, not
  against the model; the plan checks' handling of joins that may be done
  early is brute-forced by `rules.rs`.
- Panics in modules, and subplans: ordinary tests only.
- Services (retries, circuit breakers, rate limits) and the server: their own
  tests, load tests, soaks, fuzzing and HTTP/2 conformance (see
  [Load, soak and fuzzing](load-soak-fuzz.md)).

## See also

- [Testing plans](plans.md): testing your own plans.
- [Plans](../core/plans.md#what-is-checked-when-a-plan-loads): the rules the plan checks enforce.
