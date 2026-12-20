#!/usr/bin/env bash
# Kafka soak: run the Kafka example (a source whose plan publishes every
# record of `soak-in` on to `soak-out`) under a steady produce rate, and
# sample the server's memory, threads and open file descriptors, and its lag.
# Fails if, between the second quarter of the run (after warm-up) and the
# last, average memory grows more than 10% and more than 8 MB, or the lowest
# count of file descriptors grows more than 10% + 16 or of threads more than
# 25% + 8; if the lag in the last quarter goes past 30 seconds of records or
# keeps rising; if, once the load stops, the group doesn't catch up within
# 2 minutes (every record processed and committed); or if the server panics
# or stops before the end.
#
#   scripts/soak-kafka.sh [duration_seconds=86400] [rate_per_second=1000] [out_dir=target/soak-kafka]
#
# Needs a broker at $KAFKA_BROKERS (default 127.0.0.1:9092;
# benchmarks/kafka-vs-spring/scripts/kafka.sh start runs one) with the topics
# `soak-in` and `soak-out` (6 partitions each), and a release build:
# cargo build --release -p forkline-kafka-example. The nightly CI run
# includes it for 30 minutes; run the 24-hour soak before a release on fixed
# hardware.
set -euo pipefail

DURATION=${1:-86400}
RATE=${2:-1000}
OUT=${3:-target/soak-kafka}
BROKERS=${KAFKA_BROKERS:-127.0.0.1:9092}
INTERVAL=$(( DURATION / 120 > 5 ? DURATION / 120 : 5 ))
BIN=target/release
GROUP="soak-$(date +%s)"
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
routes = { "soak-in" = "forward" }
client = { "auto.offset.reset" = "latest" }
[admin]
addr = "127.0.0.1:16792"
[telemetry]
log_format = "json"
filter = "warn"
TOML
sed "s/127.0.0.1:9092/$BROKERS/" examples/kafka/services.toml > "$OUT/services.toml"

"$BIN/forkline-kafka-example" serve --config "$OUT/server.toml" \
  --plans examples/kafka/plans.toml --services "$OUT/services.toml" > "$OUT/server.log" 2>&1 &
SERVER=$!
trap 'kill $SERVER $LOAD 2>/dev/null || true' EXIT
for _ in $(seq 1 100); do curl -sf -o /dev/null http://127.0.0.1:16792/healthz && break; sleep 0.1; done
# Wait for the group to get its partitions before producing.
for _ in $(seq 1 300); do
  curl -s http://127.0.0.1:16792/admin/sources | grep -q '"partition"' && break; sleep 0.1
done

"$BIN/kafka-load" produce "$BROKERS" soak-in "$RATE" "$DURATION" > "$OUT/produced.txt" 2> "$OUT/load.err" &
LOAD=$!

threads() {
  if [ -r "/proc/$1/status" ]; then awk '/^Threads:/ { print $2 }' "/proc/$1/status"
  else ps -M -p "$1" 2>/dev/null | tail -n +2 | wc -l | tr -d ' '; fi
}
fds() {
  if [ -d "/proc/$1/fd" ]; then ls "/proc/$1/fd" | wc -l | tr -d ' '
  else lsof -p "$1" 2>/dev/null | wc -l | tr -d ' '; fi
}

echo "elapsed_s,rss_kb,threads,fds,lag" > "$OUT/samples.csv"
START=$(date +%s)
while kill -0 "$LOAD" 2>/dev/null; do
  if ! kill -0 "$SERVER" 2>/dev/null; then
    echo "FAIL: the server stopped during the run; see $OUT/server.log"
    exit 1
  fi
  NOW=$(( $(date +%s) - START ))
  RSS=$(ps -o rss= -p "$SERVER" | tr -d ' ')
  LAG=$("$BIN/kafka-load" lag "$BROKERS" "$GROUP" soak-in 2>/dev/null || echo "")
  echo "$NOW,$RSS,$(threads "$SERVER"),$(fds "$SERVER"),$LAG" >> "$OUT/samples.csv"
  sleep "$INTERVAL"
done
wait "$LOAD" || { echo "FAIL: the load failed: $(cat "$OUT/load.err")"; exit 1; }

# Once the load stops, the group must catch up: every record processed and
# its offset committed.
CAUGHT_UP=no
for _ in $(seq 1 120); do
  if [ "$("$BIN/kafka-load" lag "$BROKERS" "$GROUP" soak-in 2>/dev/null)" = "0" ]; then CAUGHT_UP=yes; break; fi
  sleep 1
done
curl -s http://127.0.0.1:16792/metrics > "$OUT/metrics.txt"
kill -TERM "$SERVER"; wait "$SERVER" || true

python3 -I - "$OUT" "$RATE" "$CAUGHT_UP" <<'PY' | tee "$OUT/summary.txt"
import csv, re, sys
out, rate, caught_up = sys.argv[1], int(sys.argv[2]), sys.argv[3] == "yes"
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
lag, lag_early, lag_late = quarters("lag")
if lag:
    print(f"lag: second quarter max {max(lag_early)}, last quarter max {max(lag_late)} records")
    if max(lag_late) > 30 * rate:
        problems.append(f"lag reached {max(lag_late)} records, more than 30 s of records")
    if min(lag_late) > max(lag_early) + 5 * rate:
        problems.append(f"lag kept rising: last quarter's least {min(lag_late)}, second quarter's most {max(lag_early)}")
produced = int(open(f"{out}/produced.txt").read().strip() or 0)
metrics = open(f"{out}/metrics.txt").read()
ok = sum(float(m) for m in re.findall(r'forkline_kafka_records_total\{[^}]*outcome="ok"[^}]*\} (\S+)', metrics))
print(f"produced {produced}, processed {ok:.0f} (at least once), caught up: {caught_up}")
if not caught_up:
    problems.append("the group didn't catch up within 2 minutes of the load stopping")
if ok < produced:
    problems.append(f"processed {ok:.0f} of {produced} records")
log = open(f"{out}/server.log", errors="replace").read()
if "panicked" in log:
    problems.append("the server log has a panic")
if problems:
    sys.exit("FAIL: " + "; ".join(problems))
print("ok")
PY
echo
