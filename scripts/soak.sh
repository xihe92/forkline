#!/usr/bin/env bash
# Soak test: run the soak server (examples/soak) under steady load on two
# routes, and sample its memory, threads and open file descriptors. `/quote`
# is the orders example's plan (fork, branch, join, two backend calls), at the
# same rate as earlier soaks so their numbers compare; `/full` uses every
# plan feature on every request (call, for_each, multibranch, partial join,
# spawn, detached paths, a thread pool, execute_plan, gRPC) and checks its
# own answer.
#
# Fails if, between the second quarter of the run (after warm-up) and the
# last, average memory grows more than 10% and more than 8 MB, or the lowest
# count of open file descriptors grows more than 10% + 16 or of threads more
# than 25% + 8 (connection pools make the peaks swing; a leak raises the
# floor); if more than 0.1% of either route's requests fail or get a non-2xx
# answer; if `full` gave a single wrong answer (`soak check failed`); if any
# node of `full` or the plans it calls never ran, or a rare case (an empty
# multibranch, a collected failure, an `fx` fallback, a mirror cancelled by
# the partial join, an audit cut at the deadline) never came up, or an audit
# outlived its deadline; or if the server panics or stops before the end.
#
# Built with jemalloc (cargo build --release -p forkline-soak --features
# jemalloc), the server reports the bytes it really uses apart from the memory
# the allocator holds for reuse; the run then also fails if the lowest count of
# allocated bytes grows more than 10% and more than 2 MB.
#
#   scripts/soak.sh [duration_seconds=86400] [quote_rate=5000] [out_dir=target/soak] [full_rate=1000]
#
# Needs: a release build (cargo build --release -p forkline-soak -p
# forkline-orders --bins; the orders backend serves both plans' backends) and
# oha.
# Runs on Linux and macOS. The nightly CI run includes it for 30 minutes when
# main changed; run the 24-hour soak before a release on fixed hardware.
set -euo pipefail

DURATION=${1:-86400}
RATE=${2:-5000}
OUT=${3:-target/soak}
FULL_RATE=${4:-1000}
INTERVAL=$(( DURATION / 120 > 5 ? DURATION / 120 : 5 ))
BIN=target/release
mkdir -p "$OUT"

cat > "$OUT/server.toml" <<TOML
[[http]]
addr = "127.0.0.1:18181"
routes = { "/quote" = "quote", "/full" = "full", "/soak/stats" = "stats" }
[[grpc]]
addr = "127.0.0.1:18182"
methods = { Stock = "stock" }
[pools.cpu]
threads = 2
[admin]
addr = "127.0.0.1:16791"
[admission]
red = 4000
green = 3000
[telemetry]
log_format = "json"
filter = "warn"
TOML

"$BIN/orders-backend" > "$OUT/backend.log" 2>&1 &
BACKEND=$!
trap 'kill $BACKEND $SERVER $LOAD $FULL 2>/dev/null || true' EXIT
for _ in $(seq 1 100); do curl -sf -o /dev/null http://127.0.0.1:9001/prices/tea && break; sleep 0.1; done

"$BIN/forkline-soak" serve --config "$OUT/server.toml" \
  --plans examples/soak/plans.toml --services examples/soak/services.toml > "$OUT/server.log" 2>&1 &
SERVER=$!
for _ in $(seq 1 100); do curl -sf -o /dev/null http://127.0.0.1:16791/healthz && break; sleep 0.1; done

oha -z "${DURATION}s" -q "$RATE" -c 64 -m POST -d '{"items":[{"sku":"tea","qty":2}],"delivery":"standard","postcode":"10115"}' \
  --no-tui --output-format json http://127.0.0.1:18181/quote > "$OUT/oha.json" 2> "$OUT/oha.err" &
LOAD=$!
# No seed in the body: `full` takes it from the request id, so every request
# takes its own paths.
oha -z "${DURATION}s" -q "$FULL_RATE" -c 32 -m POST \
  -d '{"items":[{"sku":"tea","qty":2},{"sku":"cup","qty":1},{"sku":"pot","qty":1},{"sku":"mat","qty":3}],"postcode":"10115"}' \
  --no-tui --output-format json http://127.0.0.1:18181/full > "$OUT/oha-full.json" 2> "$OUT/oha-full.err" &
FULL=$!

# Linux reads /proc; macOS has neither, so it asks ps and lsof (whose count
# includes mapped files, a constant offset).
threads() {
  if [ -r "/proc/$1/status" ]; then awk '/^Threads:/ { print $2 }' "/proc/$1/status"
  else ps -M -p "$1" 2>/dev/null | tail -n +2 | wc -l | tr -d ' '; fi
}
fds() {
  if [ -d "/proc/$1/fd" ]; then ls "/proc/$1/fd" | wc -l | tr -d ' '
  else lsof -p "$1" 2>/dev/null | wc -l | tr -d ' '; fi
}

# jemalloc's statistics from /metrics, in kB: "allocated,resident", or ","
# when the server runs on another allocator.
allocator() {
  curl -s --max-time 5 http://127.0.0.1:16791/metrics | awk '
    $1 == "forkline_allocator_allocated_bytes" { a = int($2 / 1024) }
    $1 == "forkline_allocator_resident_bytes"  { r = int($2 / 1024) }
    END { print a "," r }'
}

echo "elapsed_s,rss_kb,threads,fds,allocated_kb,resident_kb" > "$OUT/samples.csv"
START=$(date +%s)
while kill -0 "$LOAD" 2>/dev/null; do
  if ! kill -0 "$SERVER" 2>/dev/null; then
    echo "FAIL: the server stopped during the run; see $OUT/server.log"
    exit 1
  fi
  NOW=$(( $(date +%s) - START ))
  RSS=$(ps -o rss= -p "$SERVER" | tr -d ' ')
  echo "$NOW,$RSS,$(threads "$SERVER"),$(fds "$SERVER"),$(allocator)" >> "$OUT/samples.csv"
  sleep "$INTERVAL"
done
wait "$LOAD" || true
wait "$FULL" || true

# Let the last detached audits finish, then read the counters and metrics.
sleep 1
curl -s -X POST http://127.0.0.1:18181/soak/stats > "$OUT/stats.json"
curl -s http://127.0.0.1:16791/metrics > "$OUT/metrics.txt"
kill -TERM "$SERVER"; wait "$SERVER" || true

python3 -I - "$OUT" examples/soak/plans.toml <<'PY' | tee "$OUT/summary.txt"
import csv, json, re, sys

def load_plans(path):
    # The plans' nodes and terminals, read without tomllib (Python 3.11+).
    plans, plan, in_nodes = {}, None, False
    for line in open(path):
        line = line.split("#", 1)[0].rstrip()
        m = re.match(r'\[plans\.(\w+)(\.nodes)?\]$', line)
        if m:
            plan, in_nodes = m.group(1), bool(m.group(2))
            plans.setdefault(plan, {"nodes": [], "terminal": None})
            continue
        if line.startswith("["):
            plan = None
            continue
        if plan is None:
            continue
        m = re.match(r'(\w+)\s*=\s*(.*)$', line)
        if m and in_nodes:
            plans[plan]["nodes"].append(m.group(1))
        elif m and m.group(1) == "terminal":
            plans[plan]["terminal"] = m.group(2).strip('"')
    return plans

out, plans_file = sys.argv[1], sys.argv[2]
rows = list(csv.DictReader(open(f"{out}/samples.csv")))
for name in ("oha", "oha-full"):
    if not open(f"{out}/{name}.json").read().strip():
        err = open(f"{out}/{name}.err", errors="replace").read().strip()
        sys.exit(f"FAIL: {name} produced no report: {err or 'no error output'}")
if len(rows) < 8:
    sys.exit(f"FAIL: only {len(rows)} samples; run longer")

def quarters(column):
    values = [int(r[column]) for r in rows if r.get(column)]
    q = max(1, len(values) // 4)
    return values, values[q:2 * q], values[-q:]   # skip the warm-up quarter

problems = []
rss, rss_early, rss_late = quarters("rss_kb")
early, late = sum(rss_early) / len(rss_early), sum(rss_late) / len(rss_late)
growth = (late - early) / early * 100 if early else 0
print(f"rss: start {rss[0]} kB, second quarter {early:.0f} kB, last quarter {late:.0f} kB, growth {growth:+.1f}%")
# Both a share and an amount: the allocator grows in steps of a few MB, which
# alone is over 10% of a 12 MB process, while a real leak at this rate
# (100 bytes a request is 900 MB in 30 minutes) is far past both.
if growth >= 10 and late - early > 8192:
    problems.append(f"memory grew {growth:+.1f}% ({(late - early) / 1024:.1f} MB)")
# File descriptors and threads are compared by their floor, the lowest count
# in each quarter: connection pools and Tokio's blocking pool grow under
# bursts and shrink when idle, so peaks move around, but a leak never gives
# its descriptor or thread back and so raises the floor.
for column, pct, slack in (("fds", 10, 16), ("threads", 25, 8)):
    values, first_q, last_q = quarters(column)
    limit = min(first_q) * (1 + pct / 100) + slack
    print(
        f"{column}: start {values[0]}, second quarter {min(first_q)}-{max(first_q)}, "
        f"last quarter {min(last_q)}-{max(last_q)} (last floor limit {limit:.0f})"
    )
    if min(last_q) > limit:
        problems.append(f"the {column} floor rose from {min(first_q)} to {min(last_q)}")
# With jemalloc: the bytes in live allocations, what a leak makes grow. Unlike
# resident memory it excludes what the allocator keeps for reuse, so it is
# compared by its floor with a tighter amount (pools still make it swing).
allocated, a_early, a_late = quarters("allocated_kb")
if len(allocated) >= 8:
    _, r_early, r_late = quarters("resident_kb")
    floor_growth = (min(a_late) - min(a_early)) / min(a_early) * 100 if min(a_early) else 0
    print(
        f"jemalloc allocated: start {allocated[0]} kB, second quarter {min(a_early)}-{max(a_early)} kB, "
        f"last quarter {min(a_late)}-{max(a_late)} kB (floor {floor_growth:+.1f}%); "
        f"resident: second quarter {min(r_early)}-{max(r_early)} kB, last quarter {min(r_late)}-{max(r_late)} kB"
    )
    if floor_growth >= 10 and min(a_late) - min(a_early) > 2048:
        problems.append(f"allocated bytes' floor grew {floor_growth:+.1f}% ({(min(a_late) - min(a_early)) / 1024:.1f} MB)")
elif allocated:
    problems.append(f"only {len(allocated)} allocator samples")

for route, name in (("quote", "oha"), ("full", "oha-full")):
    d = json.load(open(f"{out}/{name}.json")); s = d["summary"]; p = d["latencyPercentiles"]
    total = sum(d["statusCodeDistribution"].values())
    # The /quote line keeps its old shape, so it compares with earlier soaks.
    label = "requests" if route == "quote" else "full requests"
    print(f"{label} {total}, {s['requestsPerSec']:.0f}/s, success {s['successRate'] * 100:.3f}%, "
          f"p50 {p['p50'] * 1e3:.2f} ms, p99 {p['p99'] * 1e3:.2f} ms, status {d['statusCodeDistribution']}")
    if total == 0:
        problems.append(f"/{route}: no requests completed")
    if s["successRate"] <= 0.999:
        problems.append(f"/{route}: success rate {s['successRate'] * 100:.3f}% (connection errors)")
    not_ok = sum(n for code, n in d["statusCodeDistribution"].items() if not code.startswith("2"))
    if total and not_ok / total > 0.001:
        problems.append(f"/{route}: {not_ok} of {total} answers were not 2xx")
log = open(f"{out}/server.log", errors="replace").read()
if "panicked" in log:
    problems.append("the server log has a panic")
# A wrong answer is a bug, not load: one fails the run.
wrong = log.count("soak check failed")
if wrong:
    problems.append(f"{wrong} wrong answers from /full (soak check failed; see server.log)")

# Every node of `full` and the plans it calls ran (terminal nodes run only on
# failure, so they are left out), and every rare case came up.
plans = load_plans(plans_file)
metrics = open(f"{out}/metrics.txt").read()
ran = set()
for labels, count in re.findall(r'forkline_node_duration_seconds_count\{([^}]*)\} (\S+)', metrics):
    d = dict(re.findall(r'(\w+)="([^"]*)"', labels))
    if float(count) > 0:
        ran.add((d.get("plan"), d.get("node")))
never = [f"{plan}.{node}" for plan in ("full", "price_cart", "price_line", "stock", "fx")
         for node in plans[plan]["nodes"] if node != plans[plan]["terminal"] and (plan, node) not in ran]
if never:
    problems.append(f"nodes that never ran: {', '.join(never)}")
stats = json.load(open(f"{out}/stats.json"))
print("full: " + ", ".join(f"{k} {v}" for k, v in sorted(stats.items())))
cancelled = stats["mirrors_started"] - stats["mirrors_finished"]
for what, n in (("an empty multibranch", stats["empty_choices"]), ("a collected failure", stats["collected_failures"]),
                ("an fx fallback", stats["fx_fallbacks"]), ("a mirror cancelled by the partial join", cancelled),
                ("an audit cut at the deadline", stats["overruns_started"])):
    if n == 0:
        problems.append(f"never {what}")
if stats["overruns_finished"]:
    problems.append(f"{stats['overruns_finished']} audits outlived their deadline")
if stats["check_failures"]:
    problems.append(f"{stats['check_failures']} check failures counted")
if problems:
    sys.exit("FAIL: " + "; ".join(problems))
print("ok")
PY
