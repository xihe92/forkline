#!/usr/bin/env bash
# Admin work must not slow traffic. Serve the quote plan at a fixed rate
# in rounds, alternately alone and while a second client fetches the plan
# graph page, its live stats and /metrics as fast as it can, and fail if the
# median p99 of the loaded rounds is more than LIMIT percent above that of
# the quiet ones. Alternating rounds keeps a noisy machine from deciding it.
#
# The admin client keeps its connections open, as a scraper or the page
# does. Opening a new connection per request at thousands a second costs the
# machine's kernel enough to slow everything on it, admin server or not.
#
#   scripts/admin-load-check.sh [seconds=20] [rate=2000] [limit_percent=5] [rounds=3] [out=target/admin-load-check]
#
# Needs a release build (cargo build --release -p forkline-orders --bins),
# oha, curl and python3. Run from the repository root; CI runs it nightly.
set -euo pipefail

SECONDS_PER_ROUND=${1:-20}
RATE=${2:-2000}
LIMIT=${3:-5}
ROUNDS=${4:-3}
OUT=${5:-target/admin-load-check}
BIN=target/release
mkdir -p "$OUT"

cat > "$OUT/server.toml" <<TOML
[[http]]
addr = "127.0.0.1:18383"
routes = { "/quote" = "quote" }
[admin]
addr = "127.0.0.1:16793"
[telemetry]
log_format = "text"
filter = "warn"
TOML

"$BIN/orders-backend" > "$OUT/backend.log" 2>&1 &
BACKEND=$!
trap 'kill $BACKEND ${SERVER:-} ${HAMMER:-} 2>/dev/null || true' EXIT
for _ in $(seq 1 100); do curl -sf -o /dev/null http://127.0.0.1:9001/prices/tea && break; sleep 0.1; done

"$BIN/forkline-orders" serve --config "$OUT/server.toml" \
  --plans examples/orders/plans.toml --services examples/orders/services.toml > "$OUT/server.log" 2>&1 &
SERVER=$!
for _ in $(seq 1 100); do curl -sf -o /dev/null http://127.0.0.1:16793/healthz && break; sleep 0.1; done

traffic() {
  oha -z "${SECONDS_PER_ROUND}s" -q "$RATE" -c 64 -m POST -d '{"items":[{"sku":"tea","qty":2}],"delivery":"standard","postcode":"10115"}' \
    --no-tui --output-format json http://127.0.0.1:18383/quote > "$OUT/$1.json" 2>> "$OUT/oha.err"
}

# Warm up, so the first quiet round isn't the one paying for cold caches.
oha -z 3s -q "$RATE" -c 64 -m POST -d '{"items":[{"sku":"tea","qty":2}],"delivery":"standard","postcode":"10115"}' --no-tui \
  http://127.0.0.1:18383/quote > /dev/null 2>&1

for round in $(seq 1 "$ROUNDS"); do
  traffic "quiet-$round"
  python3 -I - "$OUT/hammer-$round.txt" <<'PY' &
import http.client, sys, threading, time
paths = ["/admin/plans/quote/graph", "/admin/plans/quote/stats", "/metrics"]
count = [0] * len(paths)
def hammer(i):
    conn = http.client.HTTPConnection("127.0.0.1", 16793, timeout=5)
    while True:
        for j, path in enumerate(paths):
            conn.request("GET", path)
            res = conn.getresponse()
            res.read()
            if res.status != 200:
                raise SystemExit(f"{path}: {res.status}")
            count[j] += 1
threads = [threading.Thread(target=hammer, args=(i,), daemon=True) for i in range(4)]
for t in threads:
    t.start()
started = time.time()
try:
    while True:
        time.sleep(1)
        with open(sys.argv[1], "w") as f:
            f.write(f"{sum(count) / (time.time() - started):.0f} admin requests/s\n")
except KeyboardInterrupt:
    pass
PY
  HAMMER=$!
  sleep 1
  traffic "loaded-$round"
  kill "$HAMMER" 2>/dev/null || true
  wait "$HAMMER" 2>/dev/null || true
  HAMMER=
done

python3 -I - "$OUT" "$ROUNDS" "$LIMIT" <<'PY'
import json, statistics, sys
out, rounds, limit = sys.argv[1], int(sys.argv[2]), float(sys.argv[3])
def p99(name):
    d = json.load(open(f"{out}/{name}.json"))
    failed = sum(n for code, n in d["statusCodeDistribution"].items() if not code.startswith("2"))
    if failed or d["summary"]["successRate"] < 0.999:
        sys.exit(f"FAIL: {name}: requests failed: {d['statusCodeDistribution']}")
    return d["latencyPercentiles"]["p99"] * 1e3
quiet = [p99(f"quiet-{r}") for r in range(1, rounds + 1)]
loaded = [p99(f"loaded-{r}") for r in range(1, rounds + 1)]
hammer = [open(f"{out}/hammer-{r}.txt").read().strip() for r in range(1, rounds + 1)]
q, l = statistics.median(quiet), statistics.median(loaded)
rise = 100 * (l - q) / q
summary = (f"p99 alone {', '.join(f'{x:.2f}' for x in quiet)} ms (median {q:.2f}); "
           f"under admin load {', '.join(f'{x:.2f}' for x in loaded)} ms (median {l:.2f}); "
           f"rise {rise:+.1f}% (limit {limit:.0f}%); admin load: {'; '.join(hammer)}")
open(f"{out}/summary.txt", "w").write(summary + "\n")
print(summary)
if rise > limit:
    sys.exit(f"FAIL: serving p99 rose {rise:.1f}% under admin load, more than {limit:.0f}%")
PY
