# The plan graph

The admin server draws every loaded plan, the way Airflow draws a DAG: each
node with its contract, and its live health from the server's own counters.
Open `/admin/` on the admin listener and pick a plan.

> **If you know Spring:** Spring Boot has no equivalent: Actuator's
> `/actuator/beans` and `/actuator/mappings` list what is wired, as JSON.
> Here the wiring is the request flow, so it is drawn, and each step's
> numbers are on it.

![The notify plan as the graph page draws it, before live numbers: decode forks into price and the channels multibranch; email and sms meet at receipts; price and receipts meet at collect](../images/plans/notify.svg)

## What the page shows

`/admin/` lists the plans; each links to its graph page. The page loads
nothing from outside the admin server, and needs no setup.

- **The drawing.** Nodes run left to right in the order a request reaches
  them. Branches and multibranches are drawn as decisions, joins as merges,
  and a fork with `spawn = true` carries a badge. Links out of a branch carry
  their labels; links into paths that keep running after the reply are
  dashed. The terminal node sits apart, since it can run after any node.
- **A node's contract.** Click a box for its keys, each with its access word
  and type, and which nodes write and read it; the services and pools it
  uses; and its live numbers. Hover a link to see the keys its target reads
  that were written upstream of it.
- **Live health.** The page polls `stats` every 5 seconds and works out, over
  the readings it holds (up to the last 5 minutes since it opened), each
  node's calls per second, p50 and p99, error rate and the requests inside it
  now. A node's outline turns amber when its p99 reaches 25% of the plan's
  time budget or its error rate 1%, and red at 50% or 5%. Deadline errors are
  counted apart: they land on whichever node was running when the budget ran
  out, often a victim of a slower node upstream. At each fork, the path with
  the highest summed p99 is drawn thicker, since the join waits for it; sums
  of per-node p99 aren't the path's p99, so the page calls it an
  approximation.

Percentiles come from histogram buckets, so the page shows each as "≤" the
bucket's upper bound, as Prometheus' `histogram_quantile` would round up.
The server keeps no history: the numbers are the same running totals
`/metrics` exports, and for history over days, Prometheus and Grafana do it
from `/metrics`.

Plans with more than 500 nodes get the JSON description only; the page would
take too long to lay out. The drawing is built once per snapshot, on the
admin runtime's blocking pool.

At most 4 admin requests other than the probes run at once; the rest wait.
`/healthz` and `/readyz` never wait behind them.

The page is read-only. Every name and type is escaped, and its responses
carry a Content-Security-Policy that allows nothing but the admin server
itself, and `X-Frame-Options: DENY`. Like the rest of the admin listener, it
has no login: keep it on a private address and use `allow`.

## The numbers behind it

`GET /admin/plans/{name}/stats` returns the running totals the page polls,
as JSON: per node its duration histogram (bucket bounds and counts), errors
by kind, slow polls and requests inside it now, plus the pools and services
it uses; for the plan, requests by outcome, its duration histogram, and the
listeners' requests in flight and refusals. The counts run from the process
start, so a reader works out rates from two readings, as the page does.

## From the command line

The same drawing comes from the plan files, with no server running:

```sh
my-service graph --plans plans.toml --plan quote --format svg > quote.svg
forkline-plan graph plans.toml --plan quote --format mermaid
```

See [Drawing a plan](../core/plans.md#drawing-a-plan).

## See also

- [Admin endpoints](admin.md): the listener, its allow-list and threads.
- [Metrics reference](../appendix/metrics.md): `forkline_node_in_flight` and
  the rest.
