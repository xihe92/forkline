# Plans

A plan is a named graph of nodes in `plans.toml`. Each node runs one
registered module; links say which node runs after which. One file holds any
number of plans, and a listener routes each request to one of them.

> **If you know Spring:** a plan does the job of a functional endpoint's
> `RouterFunction` and the handler behind it, but as data. Where WebFlux wires
> a route to code with `route(GET("/quote"), handler::quote)`, Forkline maps
> the route to a plan in `server.toml` and the plan wires the steps.

## A first plan

This plan prices an order with standard or express delivery, depending on a
flag in the request:

```toml
{{#include ../../snippets/plans.toml:quote}}
```

Drawn by `graph` (see [Drawing a plan](#drawing-a-plan)):

![The quote plan: decode, then the route branch choosing standard or express, both linking straight to encode; the error node sits apart](../images/plans/quote.svg)

Read it top to bottom:

- `root` is the node every request starts at; it must run a decode module.
- `terminal` is the node that builds the reply when anything fails; it must run
  a terminal module.
- `time_budget_ms` is how long a request may take, counted from when the
  listener received it.
- `links` are the edges. `"route -> standard : standard"` is a labelled link
  out of a branch: when the `ByFlag` module behind `route` returns the label
  `standard`, the `standard` node runs.
- `[plans.quote.nodes]` names each node and the module it runs. `standard`
  and `express` run the same module with different `config` tables.

The modules themselves are in [Modules](modules.md), and the branch in
[Branching and forking](branching.md).

## Plan settings

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `root` | string | required | Node every request starts at (a decode module) |
| `terminal` | string | required | Node that answers when the plan fails (a terminal module) |
| `time_budget_ms` | integer | `1000` | Time a request may take, from when it was received |
| `on_conflict` | `"error"` or `"drop"` | `"error"` | What a join does with a key several paths changed and the join didn't resolve |
| `choice_cases` | integer | `1024` | Most combinations of branch choices the data check tries for one read it can't settle at once; `0` tries none (see [What is checked](#what-is-checked-when-a-plan-loads)) |
| `links` | list of strings | `[]` | Edges: `"from -> to"`, or `"from -> to : label"` out of a branch |
| `nodes` | table | required | Nodes by name |

Each node:

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `module` | string | required | Name the module was registered under |
| `config` | table | none | The module's own settings, parsed into its `Config` type |
| `rename` | table | `{}` | Contract keys renamed for this node: `{ local = "plan_key" }` |
| `spawn` | boolean | `false` | On a fork or multibranch: run each path on its own task (for CPU-heavy paths) |

Node names and labels used in `links` are letters, digits, `_` and `-`.

## Renaming keys

A module's contract names its keys, but a plan may need the same module to
write different keys at different nodes. `rename` maps the module's name for a
key to the name the plan uses. In this plan, two nodes run `Notify` and each
writes its `receipt` under its own name, so the join can tell them apart:

```toml
email = { module = "Notify", config = { channel = "email" }, rename = { receipt = "email_receipt" } }
sms   = { module = "Notify", config = { channel = "sms" }, rename = { receipt = "sms_receipt" } }
```

## What is checked when a plan loads

Forkline checks every plan when the server starts and on every reload, and
reports every problem at once. A plan with any problem is rejected whole; on a
reload, the running plans stay in place. [Plan checks by
example](plan-checks.md) shows the rules about where paths meet and what a
node can read, each on a small plan.

Graph rules:

- `root` and `terminal` exist and are different nodes; the root has no incoming
  links and the terminal has no links at all;
- links name existing nodes, aren't listed twice and don't link a node to
  itself; the links form no cycle;
- every node is reachable from the root;
- out of a branch, every link carries a label and no label repeats; out of any
  other node, no link carries one;
- `time_budget_ms` is greater than 0.

Module rules:

- every `module` is registered, and its `config` parses into the module's
  config type (unknown keys are rejected when the type says so) and passes the
  module's own `build` checks;
- the root runs a decode module, and a decode module runs only at the root;
  the terminal runs a terminal module, and nowhere else;
- a node with labelled links runs a branch or multibranch module; a node with
  two or more incoming links runs a join module, unless no two of them can
  carry a path in the same request (they come through different arms of a
  branch); a join has at least two;
- there is exactly one encode node, and it has no outgoing links;
- `spawn = true` is set only on a fork or a multibranch;
- services and thread pools a module resolves while it is built exist.

Data rules:

- a key has the same type everywhere in the plan;
- `rename` names keys the module has, and doesn't map two keys to one;
- an engraved key is written once: no write of it, of any kind, comes after
  the engraving, or runs in the same request and meets it at a join. Writes
  on different arms of one branch, on paths that never meet, and before the
  engraving (unless their value goes round it to a join) are fine. Where the
  quick rules can't tell, because the same branch choice keeps two writes
  apart, each combination of choices around them is tried, as for reads
  below;
- every key a node needs (`read key: T`) is there in every request that gets
  to the node, whatever its branches and multibranches choose. Only an
  engraving makes a key sure to be there. Where links meet, the check follows
  the [merge rules](request-map.md#values-at-a-fork): at a join after a fork,
  a key engraved on any path counts, provided a path that brings it is sure
  to arrive; after a branch, it must be there whichever arm runs; after a
  multibranch, whichever set of arms runs (with no arm, the join doesn't
  run). After a `PartialJoin`, a key must be on every incoming link. At a
  node that isn't a join, only one path arrives, so the key must be there on
  every link. A join's own reads happen before the merge, so the key must be
  on every incoming link and where the paths parted;
- the terminal reads keys only as an `Option`: it can run after a failure
  anywhere, so no key is sure to be there.

A plan without a `terminal` is a called plan, run only by `call` and
`for_each` nodes; [Calling plans](calling-plans.md#what-is-checked-when-the-plans-load)
lists what is checked on top for it and for the nodes that call it.

  These rules look at each node once, so where two links lack a key because
  of the same branch choice, they can't tell that the key always arrives. A
  read they reject is tried again with each combination of the branch and
  multibranch choices before it, up to the plan's `choice_cases` (1,024 by
  default): it is rejected only if one combination leaves the key missing,
  and the message names it:

  ```text
  plan `quote`, node `total`: reads `price`, but when `route` picks `express`,
  nothing on the way writes it (read it as an `Option` if it may be absent)
  ```

  Past `choice_cases`, the read is rejected, and the message says the check
  stopped there.

Warnings don't reject the plan; they are logged when it loads and printed by
`check`, and flag shapes that are almost always mistakes:

- a branch that every path to the reply passes through has an arm that can't
  reach the encode node. Whenever the branch chooses that arm, the request
  fails with `no running path can reach the encode node`. To refuse a request,
  return an error from the branch module instead: the terminal node then
  answers it. A multibranch arm that ends early is fine, as long as another
  chosen arm goes on to the reply.

## Checking plans before you deploy

Run the same checks without starting a server:

```sh
my-service check --config server.toml --plans plans.toml --services services.toml
forkline-plan check plans.toml   # graph rules only, no modules needed
```

`check` with `--config` also checks that every route points at a plan that
exists and every pool a module asks for is configured. To make `cargo test`
fail on a broken plan, see [Testing plans](../testing/plans.md).

## Drawing a plan

Both commands also draw a plan, as SVG, Graphviz DOT or Mermaid (which GitHub
renders in Markdown):

```sh
my-service graph --plans plans.toml --plan quote --format svg > quote.svg
my-service graph --plans plans.toml --plan quote --format json   # the full description
forkline-plan graph plans.toml --plan quote --format mermaid      # structure only
```

The service's `graph` loads its modules, so the drawing knows each node's
kind and dashes the links into paths that keep running after the reply;
`--format json` prints the plan's description, contracts and key lineage
included, as the admin server's `/admin/plans/{name}` does. `forkline-plan
graph` needs no modules: it draws the nodes, links and labels, and guesses
shapes from the graph (labelled links mean a branch, two incoming links a
join).

Columns follow the order a request reaches the nodes, left to right, and the
terminal node sits apart: it can run after any node. The diagrams in this
book are drawn this way, and a test redraws them from the book's plans and
fails when one is out of date. A running server draws its plans live, with
their health: see [The plan graph](../server/plan-graph.md).

## See also

- [Plan checks by example](plan-checks.md): the checks, each on a small plan.
- [Branching and forking](branching.md): forks, branches, joins.
- [plans.toml reference](../appendix/plans-services-toml.md).
- [Hot reload](../server/reload.md): changing plans on a running server.
