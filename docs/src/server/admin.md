# Admin endpoints

The admin listener serves health checks, metrics, and the controls for
reloading and rolling back plans. It runs on its own address, separate from
the listeners that serve traffic, and only answers callers on an allow-list.

> **If you know Spring:** this is Spring Boot Actuator: `/healthz` and
> `/readyz` are the liveness and readiness probes, `/metrics` is
> `/actuator/prometheus`, and reload and rollback have no Actuator equivalent.
> Like Actuator with `management.server.port` on Tomcat, it runs on threads of
> its own; Actuator on WebFlux shares the application's event loops.

## Configuration

```toml
[admin]
addr = "127.0.0.1:6789"
allow = ["127.0.0.1/32", "::1/128", "10.0.0.0/8"]
worker_threads = 2       # the admin server's own threads (default 2)
blocking_threads = 2     # for /metrics encoding and similar work (default 2)
```

Bind the admin listener to a private address. `allow` lists the networks that
may call it, as CIDR blocks or single addresses; the default is loopback only.
Other callers get 403.

## Its own threads

The admin server runs on a Tokio runtime of its own, with `worker_threads`
threads named `forkline-admin`, never on the threads that serve traffic:

- **Admin work doesn't hold up requests.** A slow scrape or a reload never
  waits on, or makes wait, a thread that serves traffic. It does share the
  machine's cores: 200 admin requests a second, about as many as 200 open
  graph pages, add about 0.02 to 0.04 ms to traffic p99.
- **Probes answer under overload.** With every traffic thread busy, `/healthz`
  and `/readyz` still answer at once, so a loaded pod isn't restarted because
  its probes timed out.
- **Work that grows with your data stays off the admin threads too.**
  Encoding `/metrics`, whose cost grows with the number of metrics and label
  sets, runs on the admin runtime's blocking pool, at most `blocking_threads`
  at a time.
- **Reload and rollback run on the main runtime's blocking pool.** Building a
  snapshot creates service clients, and some (gRPC channels) start a
  background task on the runtime that builds them; it belongs with traffic.

The cost is 2 threads, plus blocking threads only while they work. If the
admin server ever stopped, the server would log an error and keep serving
traffic; `/healthz` would stop answering, so a liveness probe restarts the
process.

## Endpoints

| Endpoint | Answers |
| --- | --- |
| `GET /healthz` | 200 while the process runs |
| `GET /readyz` | 200 while serving; 503 once shutdown has started |
| `GET /metrics` | Every metric, in the OpenMetrics text format |
| `GET /admin/snapshot` | The running snapshot: version, config hash, plans, services, rollback history |
| `GET /admin/plans` | Every plan: name, node count, time budget |
| `GET /admin/plans/{name}` | One plan in full: nodes, links, contracts, key lineage; 404 for an unknown name |
| `GET /admin/` | A page listing the plans, linking to each one's graph |
| `GET /admin/plans/{name}/graph` | The plan graph page: the plan drawn, each node's contract, live health |
| `GET /admin/plans/{name}/stats` | Running totals for the plan and each node, which the graph page polls |
| `POST /admin/reload` | Rebuild from the files and swap it in |
| `POST /admin/rollback` | Swap back to the previous snapshot |

`/admin/snapshot` returns JSON:

```json
{
  "version": 3,
  "config_hash": "9f2c4e7a1b0d5e83",
  "plans": ["checkout", "notify", "price", "quote"],
  "services": [{ "name": "prices", "type": "forkline_services::http::HttpClient" }],
  "history": [1, 2]
}
```

## Plan descriptions

`/admin/plans/{name}` describes one plan of the running snapshot, as the
plan graph draws it. Shortened:

```json
{
  "version": 3, "name": "quote", "time_budget_ms": 100, "on_conflict": "error",
  "root": "decode", "terminal": "error",
  "nodes": [
    { "name": "standard", "module": "Delivery", "kind": "module", "spawn": false,
      "services": [], "pools": [],
      "contract": [
        { "key": "order", "access": "read", "type": "Order", "type_path": "my_app::Order" },
        { "key": "price_cents", "access": "engraved", "type": "u64", "type_path": "u64" } ] }
  ],
  "edges": [ { "from": "route", "to": "standard", "label": "standard" } ],
  "keys": [
    { "key": "order", "type": "Order", "written_by": ["decode"], "removed_by": [],
      "read_by": ["route", "standard", "express"] } ],
  "detached": [],
  "warnings": []
}
```

- `contract` lists each key under its plan name with its access word
  (`read`, `read_optional` for `read key: Option<T>`, `engraved`, `tentative`
  or `erased`); a key
  the plan renames also gives `module_key`, the module's own name for it.
- `keys` is the lineage: for every key, which nodes write, remove and read it.
- `services` and `pools` are the names the node resolved while it was built.
- `detached` names the leaves other than the encode node: paths that keep
  running after the reply. `warnings` repeats the plan's load-time warnings.
- `type` is the Rust type without module paths, `type_path` in full. Rust
  doesn't promise stable type names, so they are for people, not for tools to
  match on.
- A node's `config` table appears only with `[admin] show_config = true`,
  since config tables can hold tokens or internal addresses.

Each description is built once per snapshot, off the admin worker threads,
and served from memory until a reload or rollback changes the snapshot.

## The plan graph

`/admin/` lists the plans, each linking to a page that draws the plan and
colours it with live per-node health: see [The plan graph](plan-graph.md).

## Reload and rollback

`/admin/reload` answers `{"version": 4}` on success, or 400 with every problem
found, one per entry of `"errors"`, leaving the running snapshot in place.
`/admin/rollback` answers `{"version": 2}`, or 409 when there is no earlier
snapshot or the earlier one lacks a plan a listener serves. See
[Hot reload](reload.md).

## Probes

For Kubernetes, point the liveness probe at `/healthz` and the readiness probe
at `/readyz`. When shutdown starts, `/readyz` turns 503 at once, so the load
balancer stops sending traffic while in-flight requests finish.

## See also

- [Hot reload](reload.md).
- [Metrics reference](../appendix/metrics.md).
- [Shutdown](shutdown.md).
