// The plan graph page: polls the plan's running totals every 5 s, works out
// rates and percentiles over the readings it holds (5 minutes at most), and
// colours the drawing. The server keeps no history. Everything shown is set
// as text, never as HTML.
(() => {
  "use strict";
  const SVG = "http://www.w3.org/2000/svg";
  const EVERY_MS = 5000;
  const KEEP = 61; // readings: 5 minutes of differences
  const plan = JSON.parse(document.getElementById("plan").textContent);
  const budget = plan.time_budget_ms / 1000;
  const svg = document.querySelector("svg.forkline-plan");
  const panel = document.getElementById("panel");
  const totalsEl = document.getElementById("totals");
  const nodes = new Map(plan.nodes.map((n) => [n.name, n]));
  const lineage = new Map(plan.keys.map((k) => [k.key, k]));
  const children = new Map();
  const parents = new Map();
  for (const e of plan.edges) {
    if (!children.has(e.from)) children.set(e.from, []);
    if (!parents.has(e.to)) parents.set(e.to, []);
    children.get(e.from).push(e.to);
    parents.get(e.to).push(e.from);
  }
  const readings = [];
  let selected = null;

  const el = (tag, attrs = {}, text) => {
    const e = document.createElement(tag);
    for (const [k, v] of Object.entries(attrs)) e.setAttribute(k, v);
    if (text !== undefined) e.textContent = text;
    return e;
  };

  // ---- numbers -------------------------------------------------------------

  const since = (now, then) =>
    then
      ? {
          bounds: now.bounds,
          buckets: now.buckets.map((b, i) => Math.max(0, b - (then.buckets[i] || 0))),
          count: Math.max(0, now.count - then.count),
          sum: Math.max(0, now.sum - then.sum),
        }
      : now;

  // The upper bound of the bucket holding quantile q, in seconds, as
  // Prometheus' histogram_quantile rounds up to; null with no observations.
  const quantile = (d, q) => {
    if (!d || d.count === 0) return null;
    const target = Math.max(1, Math.ceil(q * d.count));
    let seen = 0;
    for (let i = 0; i < d.buckets.length; i++) {
      seen += d.buckets[i];
      if (seen >= target) return i < d.bounds.length ? d.bounds[i] : Infinity;
    }
    return Infinity;
  };

  const ms = (s) => {
    if (s === null || s === undefined) return "–";
    if (s === Infinity) return `> ${(1000 * plan_last_bound()).toLocaleString()} ms`;
    const v = s * 1000;
    return `≤ ${v < 1 ? v.toFixed(1) : Math.round(v).toLocaleString()} ms`;
  };
  const plan_last_bound = () => {
    const r = readings[readings.length - 1];
    const b = r ? r.duration.bounds : [10];
    return b[b.length - 1];
  };
  const rate = (n, seconds) => (seconds > 0 ? n / seconds : 0);
  const perSecond = (v) => (v >= 9.95 ? Math.round(v).toLocaleString() : v >= 0.995 ? v.toFixed(1) : v.toFixed(2));
  const pct = (v) => `${(100 * v).toFixed(v >= 0.1 ? 0 : 1)}%`;

  // What the window says about one node.
  const nodeNumbers = (name) => {
    const last = readings[readings.length - 1];
    const first = readings[0];
    const now = last.nodes.find((n) => n.name === name);
    if (!now) return null;
    const then = first !== last ? first.nodes.find((n) => n.name === name) : null;
    const seconds = (last.at_ms - first.at_ms) / 1000;
    const d = since(now.duration, then && then.duration);
    const errors = {};
    let failed = 0;
    let deadlines = 0;
    for (const [kind, n] of Object.entries(now.errors)) {
      const diff = Math.max(0, n - ((then && then.errors[kind]) || 0));
      if (diff === 0) continue;
      errors[kind] = diff;
      if (kind === "deadline") deadlines += diff;
      else failed += diff;
    }
    return {
      calls: d.count,
      perSecond: rate(d.count, seconds),
      p50: quantile(d, 0.5),
      p99: quantile(d, 0.99),
      errorRate: d.count > 0 ? failed / d.count : 0,
      deadlines,
      errors,
      slowPolls: Math.max(0, now.slow_polls - ((then && then.slow_polls) || 0)),
      inFlight: now.in_flight,
      now,
      then,
      seconds,
    };
  };

  const level = (n) => {
    if (!n || n.calls === 0) return null;
    const p99 = n.p99 === null ? 0 : n.p99;
    if (p99 >= 0.5 * budget || n.errorRate >= 0.05) return "crit";
    if (p99 >= 0.25 * budget || n.errorRate >= 0.01) return "warn";
    return null;
  };

  // ---- the drawing -----------------------------------------------------------

  const groups = new Map();
  for (const g of svg.querySelectorAll("g.node")) {
    groups.set(g.dataset.node, g);
    g.addEventListener("click", () => select(g.dataset.node));
    const box = g.getBBox();
    const stat = document.createElementNS(SVG, "text");
    stat.setAttribute("class", "stat");
    stat.setAttribute("x", String(box.x + box.width / 2));
    stat.setAttribute("y", String(box.y + box.height + 13));
    stat.setAttribute("text-anchor", "middle");
    g.appendChild(stat);
  }

  // Each link's tooltip: the keys its target reads that were written at or
  // above its source.
  const upstream = (name) => {
    const seen = new Set([name]);
    const stack = [name];
    while (stack.length) {
      for (const p of parents.get(stack.pop()) || []) {
        if (!seen.has(p)) {
          seen.add(p);
          stack.push(p);
        }
      }
    }
    return seen;
  };
  const links = new Map();
  for (const path of svg.querySelectorAll("path.link")) {
    const { from, to } = path.dataset;
    links.set(`${from}\u0000${to}`, path);
    const up = upstream(from);
    const target = nodes.get(to);
    const carried = (target ? target.contract : [])
      .filter((k) => ["in", "opt", "inout", "optunset", "inoutunset"].includes(k.access))
      .filter((k) => ((lineage.get(k.key) || {}).written_by || []).some((w) => up.has(w)))
      .map((k) => k.key);
    const title = document.createElementNS(SVG, "title");
    title.textContent = carried.length ? `${from} → ${to}: ${to} reads ${carried.join(", ")}` : `${from} → ${to}`;
    path.appendChild(title);
  }

  // The slowest path out of each fork, by the sum of per-node p99 down to
  // the end: an approximation, as the legend says.
  const markSlowest = (numbers) => {
    const weight = new Map();
    const w = (name) => {
      if (weight.has(name)) return weight.get(name);
      weight.set(name, 0);
      const own = (numbers.get(name) || {}).p99;
      const below = Math.max(0, ...(children.get(name) || []).map(w));
      const total = (own === null || own === undefined || own === Infinity ? 0 : own) + below;
      weight.set(name, total);
      return total;
    };
    for (const path of links.values()) path.classList.remove("slowest");
    for (const [name, kids] of children) {
      const kind = (nodes.get(name) || {}).kind;
      if (kids.length < 2 || kind === "branch") continue;
      let best = null;
      for (const k of kids) if (best === null || w(k) > w(best)) best = k;
      if (best !== null && w(best) > 0) {
        const path = links.get(`${name}\u0000${best}`);
        if (path) path.classList.add("slowest");
      }
    }
  };

  // ---- the side panel --------------------------------------------------------

  const table = (head, rows) => {
    const t = el("table");
    const tr = el("tr");
    for (const h of head) tr.appendChild(el("th", {}, h));
    t.appendChild(tr);
    for (const r of rows) {
      const row = el("tr");
      for (const c of r) row.appendChild(el("td", {}, c));
      t.appendChild(row);
    }
    return t;
  };

  const select = (name) => {
    if (selected && groups.get(selected)) groups.get(selected).classList.remove("selected");
    selected = name;
    if (groups.get(name)) groups.get(name).classList.add("selected");
    renderPanel();
  };

  const renderPanel = () => {
    if (!selected) return;
    const n = nodes.get(selected);
    if (!n) return;
    panel.replaceChildren();
    panel.appendChild(el("h2", {}, n.name));
    panel.appendChild(el("div", { class: "muted" }, `${n.module} · ${n.kind}${n.spawn ? " · spawn" : ""}`));

    const numbers = readings.length ? nodeNumbers(n.name) : null;
    panel.appendChild(el("h3", {}, "Now"));
    if (!numbers) {
      panel.appendChild(el("p", { class: "muted" }, "Waiting for a reading."));
    } else {
      const rows = [
        ["Calls/s", perSecond(numbers.perSecond)],
        ["p50", ms(numbers.p50)],
        ["p99", ms(numbers.p99)],
        ["Error rate", pct(numbers.errorRate)],
        ["Deadline errors", String(numbers.deadlines)],
        ["Slow polls", String(numbers.slowPolls)],
        ["Inside now", String(numbers.inFlight)],
      ];
      for (const [kind, count] of Object.entries(numbers.errors)) rows.push([`Errors: ${kind}`, String(count)]);
      panel.appendChild(table(["", `last ${Math.round(numbers.seconds)} s`], rows));
      const last = readings[readings.length - 1].nodes.find((x) => x.name === n.name);
      const first = readings[0].nodes.find((x) => x.name === n.name);
      for (const p of last.pools) {
        const was = first && first.pools.find((x) => x.name === p.name);
        const wait = since(p.wait, was && was.wait);
        panel.appendChild(el("h3", {}, `Pool ${p.name}`));
        panel.appendChild(
          table(["", ""], [
            ["Queued now", String(p.queued)],
            ["Busy threads", `${p.busy} of ${p.threads}`],
            ["Wait p99", ms(quantile(wait, 0.99))],
            ["Refused", String(Math.max(0, p.refused - ((was && was.refused) || 0)))],
          ]),
        );
      }
      for (const s of last.services) {
        const was = first && first.services.find((x) => x.name === s.name);
        const ok = since(s.ok, was && was.ok);
        const failed = since(s.error, was && was.error);
        panel.appendChild(el("h3", {}, `Service ${s.name}`));
        panel.appendChild(
          table(["", ""], [
            ["p99 (succeeded)", ms(quantile(ok, 0.99))],
            ["Failed calls", String(failed.count)],
            ["Waiting at limit", String(s.waiting)],
            ["Breaker", s.breaker_open ? "open" : "closed"],
          ]),
        );
      }
    }

    panel.appendChild(el("h3", {}, "Contract"));
    panel.appendChild(
      table(
        ["Key", "Access", "Type", "Written by", "Read by"],
        n.contract.map((k) => {
          const l = lineage.get(k.key) || { written_by: [], read_by: [] };
          const key = k.module_key ? `${k.key} (${k.module_key})` : k.key;
          return [key, k.access, k.type, l.written_by.join(", ") || "–", l.read_by.join(", ") || "–"];
        }),
      ),
    );
    if (n.services.length || n.pools.length) {
      panel.appendChild(el("h3", {}, "Uses"));
      panel.appendChild(el("div", {}, [...n.services.map((s) => `service ${s}`), ...n.pools.map((p) => `pool ${p}`)].join(", ")));
    }
  };

  // ---- polling ---------------------------------------------------------------

  const renderTotals = () => {
    const last = readings[readings.length - 1];
    const first = readings[0];
    const seconds = (last.at_ms - first.at_ms) / 1000;
    const sum = (r) => Object.values(r.requests).reduce((a, b) => a + b, 0);
    const d = since(last.duration, first !== last ? first.duration : null);
    const parts = [];
    if (first === last) {
      parts.push(["Requests in flight", String(last.listeners.in_flight)]);
      parts.push(["", "rates after the next reading"]);
    } else {
      const total = sum(last) - sum(first);
      const ok = (last.requests.ok || 0) - (first.requests.ok || 0);
      parts.push(["Requests/s", perSecond(rate(total, seconds))]);
      parts.push(["p99", ms(quantile(d, 0.99))]);
      parts.push(["Failed", total > 0 ? pct((total - ok) / total) : "0%"]);
      parts.push(["In flight", String(last.listeners.in_flight)]);
      parts.push(["Refused", String(Math.max(0, last.listeners.refused - first.listeners.refused))]);
    }
    totalsEl.replaceChildren();
    for (const [label, value] of parts) {
      const span = el("span");
      if (label) span.appendChild(el("span", { class: "muted" }, `${label} `));
      span.appendChild(el("b", {}, value));
      totalsEl.appendChild(span);
    }
  };

  const render = () => {
    const numbers = new Map();
    for (const name of nodes.keys()) numbers.set(name, nodeNumbers(name));
    for (const [name, g] of groups) {
      const n = numbers.get(name);
      g.classList.remove("lvl-warn", "lvl-crit");
      const lvl = level(n);
      if (lvl) g.classList.add(`lvl-${lvl}`);
      const stat = g.querySelector("text.stat");
      if (!stat) continue;
      if (!n || readings.length < 2) stat.textContent = n && n.inFlight ? `${n.inFlight} inside` : "";
      else if (n.calls === 0) stat.textContent = n.inFlight ? `${n.inFlight} inside` : "idle";
      else stat.textContent = `${perSecond(n.perSecond)}/s · p99 ${ms(n.p99)}${n.inFlight ? ` · ${n.inFlight} inside` : ""}`;
    }
    if (readings.length >= 2) markSlowest(numbers);
    renderTotals();
    renderPanel();
  };

  const version = Number(document.body.dataset.version);
  const poll = async () => {
    try {
      const res = await fetch("stats", { cache: "no-store" });
      if (!res.ok) throw new Error(`stats: ${res.status}`);
      const reading = await res.json();
      // A reload or rollback changed the plan: draw the new one.
      if (reading.version !== version) return location.reload();
      readings.push(reading);
      while (readings.length > KEEP) readings.shift();
      render();
    } catch (e) {
      totalsEl.replaceChildren(el("span", { class: "muted" }, `Can't read the numbers (${e.message}); retrying.`));
    }
  };
  poll();
  setInterval(poll, EVERY_MS);
})();
