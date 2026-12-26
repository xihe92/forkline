#!/usr/bin/env bash
# Kafka soak: run the soak server (examples/soak) with two consumer groups on
# `soak-in` under a steady produce rate, and sample the server's memory,
# threads and open file descriptors, and both groups' lag. Every record is an
# order:
#
# - the record-mode group runs `full` per record, the plan the HTTP soak runs
#   on `/full`: every plan feature, checking its own answer (it calls the
#   orders backend and this server's own gRPC listener, as over HTTP);
# - the batch-mode group runs `full_batch` per batch: `for_each` over the
#   records into a called plan that calls `price_cart` and checks each
#   record, then one total per batch published to `soak-out`.
#
# Fails if, between the second quarter of the run (after warm-up) and the
# last, average memory grows more than 10% and more than 8 MB, or the lowest
# count of file descriptors grows more than 10% + 16 or of threads more than
# 25% + 8; if either group's lag in the last quarter goes past 30 seconds of
# records or keeps rising; if, once the load stops, either group doesn't
# catch up within 2 minutes (every record processed and committed); if a
# single answer was wrong (`soak check failed`); if a node of the soak plans
# never ran, or a rare case never came up (as in scripts/soak.sh); or if the
# server panics or stops before the end.
#
#   scripts/soak-kafka.sh [duration_seconds=86400] [rate_per_second=1000] [out_dir=target/soak-kafka]
#
# Needs a broker at $KAFKA_BROKERS (default 127.0.0.1:9092;
# benchmarks/kafka-vs-spring/scripts/kafka.sh start runs one) with the topics
# `soak-in` and `soak-out` (6 partitions each), and a release build:
# cargo build --release -p forkline-soak -p forkline-orders -p
# forkline-kafka-example --bins. The nightly CI run includes it for 30
# minutes; run the 24-hour soak before a release on fixed hardware.
set -euo pipefail

DURATION=${1:-86400}
RATE=${2:-1000}
OUT=${3:-target/soak-kafka}
BROKERS=${KAFKA_BROKERS:-127.0.0.1:9092}
INTERVAL=$(( DURATION / 120 > 5 ? DURATION / 120 : 5 ))
BIN=target/release
GROUP="soak-$(date +%s)"
BATCH_GROUP="$GROUP-batch"
ORDER='{"items":[{"sku":"tea","qty":2},{"sku":"cup","qty":1},{"sku":"pot","qty":1},{"sku":"mat","qty":3}],"postcode":"10115"}'
mkdir -p "$OUT"

# Keep the broker's disk small: a day at 1000 records/s is about 25 GB per
# topic at Kafka's default 7-day retention. Keep 30 minutes, in 5-minute
# segments (Kafka deletes whole segments only, so the segment size bounds
# what stays past the retention).
CONFIGS=$(command -v kafka-configs || command -v kafka-configs.sh || true)
if [ -n "$CONFIGS" ]; then
  for topic in soak-in soak-out; do
    "$CONFIGS" --bootstrap-server "$BROKERS" --alter --entity-type topics --entity-name "$topic" \
      --add-config retention.ms=1800000,segment.ms=300000 > /dev/null
  done
else
  echo "note: kafka-configs isn't on the PATH, so the topics keep their retention"
fi

cat > "$OUT/server.toml" <<TOML
[[kafka]]
brokers = "$BROKERS"
group = "$GROUP"
routes = { "soak-in" = "full" }
# Records of a key in order, different keys of a partition at once: one
# record at a time per partition can't keep up with the mirrors of full,
# which wait up to 30 ms.
ordering = "key"
client = { "auto.offset.reset" = "latest" }
[[kafka]]
brokers = "$BROKERS"
group = "$BATCH_GROUP"
routes = { "soak-in" = "full_batch" }
batch = { max_records = 50, max_wait_ms = 100 }
client = { "auto.offset.reset" = "latest" }
[[http]]
addr = "127.0.0.1:18191"
routes = { "/soak/stats" = "stats" }
[[grpc]]
addr = "127.0.0.1:18182"
methods = { Stock = "stock" }
[pools.cpu]
threads = 2
[admin]
addr = "127.0.0.1:16792"
[telemetry]
log_format = "json"
filter = "warn"
TOML
cat examples/soak/services.toml examples/soak/kafka/services.toml | sed "s/127.0.0.1:9092/$BROKERS/" > "$OUT/services.toml"
cat examples/soak/plans.toml examples/soak/kafka/plans.toml > "$OUT/plans.toml"

"$BIN/orders-backend" > "$OUT/backend.log" 2>&1 &
BACKEND=$!
trap 'kill $SERVER $LOAD $BACKEND 2>/dev/null || true' EXIT
for _ in $(seq 1 100); do curl -sf -o /dev/null http://127.0.0.1:9001/prices/tea && break; sleep 0.1; done
"$BIN/forkline-soak" serve --config "$OUT/server.toml" \
  --plans "$OUT/plans.toml" --services "$OUT/services.toml" > "$OUT/server.log" 2>&1 &
SERVER=$!
for _ in $(seq 1 100); do curl -sf -o /dev/null http://127.0.0.1:16792/healthz && break; sleep 0.1; done
# Wait for both groups to get partitions before producing.
for _ in $(seq 1 300); do
  [ "$(curl -s http://127.0.0.1:16792/admin/sources | grep -o '"partition"' | head -2 | wc -l | tr -d ' ')" = 2 ] && break
  sleep 0.1
done

"$BIN/kafka-load" produce "$BROKERS" soak-in "$RATE" "$DURATION" "$ORDER" > "$OUT/produced.txt" 2> "$OUT/load.err" &
LOAD=$!

threads() {
  if [ -r "/proc/$1/status" ]; then awk '/^Threads:/ { print $2 }' "/proc/$1/status"
  else ps -M -p "$1" 2>/dev/null | tail -n +2 | wc -l | tr -d ' '; fi
}
fds() {
  if [ -d "/proc/$1/fd" ]; then ls "/proc/$1/fd" | wc -l | tr -d ' '
  else lsof -p "$1" 2>/dev/null | wc -l | tr -d ' '; fi
}

echo "elapsed_s,rss_kb,threads,fds,lag,lag_batch" > "$OUT/samples.csv"
START=$(date +%s)
while kill -0 "$LOAD" 2>/dev/null; do
  if ! kill -0 "$SERVER" 2>/dev/null; then
    echo "FAIL: the server stopped during the run; see $OUT/server.log"
    exit 1
  fi
  NOW=$(( $(date +%s) - START ))
  RSS=$(ps -o rss= -p "$SERVER" | tr -d ' ')
  LAG=$("$BIN/kafka-load" lag "$BROKERS" "$GROUP" soak-in 2>/dev/null || echo "")
  LAG_BATCH=$("$BIN/kafka-load" lag "$BROKERS" "$BATCH_GROUP" soak-in 2>/dev/null || echo "")
  echo "$NOW,$RSS,$(threads "$SERVER"),$(fds "$SERVER"),$LAG,$LAG_BATCH" >> "$OUT/samples.csv"
  sleep "$INTERVAL"
done
wait "$LOAD" || { echo "FAIL: the load failed: $(cat "$OUT/load.err")"; exit 1; }

# Once the load stops, both groups must catch up: every record processed and
# its offset committed.
CAUGHT_UP=no
for _ in $(seq 1 120); do
  if [ "$("$BIN/kafka-load" lag "$BROKERS" "$GROUP" soak-in 2>/dev/null)" = "0" ] &&
     [ "$("$BIN/kafka-load" lag "$BROKERS" "$BATCH_GROUP" soak-in 2>/dev/null)" = "0" ]; then
    CAUGHT_UP=yes; break
  fi
  sleep 1
done
sleep 1   # the last detached audits
curl -s http://127.0.0.1:18191/soak/stats > "$OUT/stats.json"
curl -s http://127.0.0.1:16792/metrics > "$OUT/metrics.txt"
kill -TERM "$SERVER"; wait "$SERVER" || true

python3 -I - "$OUT" "$RATE" "$CAUGHT_UP" "$GROUP" "$BATCH_GROUP" <<'PY' | tee "$OUT/summary.txt"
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

out, rate, caught_up = sys.argv[1], int(sys.argv[2]), sys.argv[3] == "yes"
groups = {"record mode": sys.argv[4], "batch mode": sys.argv[5]}
rows = list(csv.DictReader(open(f"{out}/samples.csv")))
if len(rows) < 8:
    sys.exit(f"FAIL: only {len(rows)} samples; run longer")

def quarters(column):
    values = [int(r[column]) for r in rows if r.get(column)]
    q = max(1, len(values) // 4)
    return values, values[q:2 * q], values[-q:]

problems = []
rss, rss_early, rss_late = quarters("rss_kb")
early, late = sum(rss_early) / len(rss_early), sum(rss_late) / len(rss_late)
growth = (late - early) / early * 100 if early else 0
print(f"rss: start {rss[0]} kB, second quarter {early:.0f} kB, last quarter {late:.0f} kB, growth {growth:+.1f}%")
if growth >= 10 and late - early > 8192:
    problems.append(f"memory grew {growth:+.1f}% ({(late - early) / 1024:.1f} MB)")
for column, pct, slack in (("fds", 10, 16), ("threads", 25, 8)):
    values, first_q, last_q = quarters(column)
    limit = min(first_q) * (1 + pct / 100) + slack
    print(f"{column}: start {values[0]}, second quarter {min(first_q)}-{max(first_q)}, "
          f"last quarter {min(last_q)}-{max(last_q)} (last floor limit {limit:.0f})")
    if min(last_q) > limit:
        problems.append(f"the {column} floor rose from {min(first_q)} to {min(last_q)}")
for column, mode in (("lag", "record mode"), ("lag_batch", "batch mode")):
    lag, lag_early, lag_late = quarters(column)
    if not lag:
        continue
    print(f"{mode} lag: second quarter max {max(lag_early)}, last quarter max {max(lag_late)} records")
    if max(lag_late) > 30 * rate:
        problems.append(f"{mode}: lag reached {max(lag_late)} records, more than 30 s of records")
    if min(lag_late) > max(lag_early) + 5 * rate:
        problems.append(f"{mode}: lag kept rising: last quarter's least {min(lag_late)}, second quarter's most {max(lag_early)}")
produced = int(open(f"{out}/produced.txt").read().strip() or 0)
metrics = open(f"{out}/metrics.txt").read()
processed = {}
for mode, group in groups.items():
    processed[mode] = sum(float(m) for m in re.findall(
        r'forkline_kafka_records_total\{(?=[^}]*source="' + re.escape(group) + r'")(?=[^}]*outcome="ok")[^}]*\} (\S+)', metrics))
print(f"produced {produced}, processed (at least once): " +
      ", ".join(f"{m} {n:.0f}" for m, n in processed.items()) + f", caught up: {caught_up}")
if not caught_up:
    problems.append("a group didn't catch up within 2 minutes of the load stopping")
for mode, n in processed.items():
    if n < produced:
        problems.append(f"{mode}: processed {n:.0f} of {produced} records")
log = open(f"{out}/server.log", errors="replace").read()
if "panicked" in log:
    problems.append("the server log has a panic")
wrong = log.count("soak check failed")
if wrong:
    problems.append(f"{wrong} wrong answers (soak check failed; see server.log)")
# Every node of the soak plans ran (terminal nodes run only on failure), and
# every rare case came up.
plans = load_plans(f"{out}/plans.toml")
ran = set()
for labels, count in re.findall(r'forkline_node_duration_seconds_count\{([^}]*)\} (\S+)', metrics):
    d = dict(re.findall(r'(\w+)="([^"]*)"', labels))
    if float(count) > 0:
        ran.add((d.get("plan"), d.get("node")))
never = [f"{plan}.{node}" for plan in ("full", "price_cart", "price_line", "stock", "fx", "full_batch", "record_total")
         for node in plans[plan]["nodes"] if node != plans[plan]["terminal"] and (plan, node) not in ran]
if never:
    problems.append(f"nodes that never ran: {', '.join(never)}")
stats = json.load(open(f"{out}/stats.json"))
print("plans: " + ", ".join(f"{k} {v}" for k, v in sorted(stats.items())))
for what, n in (("an empty multibranch", stats["empty_choices"]), ("a collected failure", stats["collected_failures"]),
                ("an fx fallback", stats["fx_fallbacks"]),
                ("a mirror cancelled by the partial join", stats["mirrors_started"] - stats["mirrors_finished"]),
                ("an audit cut at the deadline", stats["overruns_started"]), ("a batch", stats["batches"])):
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
echo
