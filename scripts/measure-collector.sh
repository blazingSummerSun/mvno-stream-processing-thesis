#!/usr/bin/env bash
# Measures the collector's capacity inside its container (same image, CPU set and memory as in experiments).
# Usage: scripts/measure-collector.sh <label> [fill-count] [open-loop-scenario.yaml]
#  1. Drain test: rated-events is filled with <fill-count> (default 20M) rated events, then the collector reads the full
#     topic; its per-second receive rate is its maximum rate (results/measurements/<label>-drain/drain.txt).
#  2. Open-loop confirmation (if a scenario is given): generator -> pipeline-baseline -> collector at that load; the
#     collector must be valid under the same rules as in a normal run (behind time, batch processing time).
# Requires jq. Fresh topics before each part.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
LABEL="$1"
FILL_COUNT="${2:-20000000}"
OPEN_LOOP_SCENARIO="${3:-}"
COMPOSE=(docker compose -f "$ROOT/infra/docker-compose.yml" --profile experiment --profile baseline)
export COLLECTOR_EXPECT_AGGREGATES=false
GIT_COMMIT="$(git -C "$ROOT" rev-parse HEAD)$(git -C "$ROOT" diff --quiet HEAD || echo "-dirty")"
export GIT_COMMIT

"$ROOT/gradlew" -q -p "$ROOT" :generator:installDist :collector:installDist :pipeline-baseline:installDist
"$ROOT/gradlew" -q -p "$ROOT" --stop >/dev/null   # free the daemon's memory for the measurement
"${COMPOSE[@]}" build --quiet
"${COMPOSE[@]}" up -d --wait kafka

echo "== Drain test: $FILL_COUNT events"
export RUN_PATH="measurements/$LABEL-drain"
DIR="$ROOT/results/$RUN_PATH"
mkdir -p "$DIR"
"$ROOT/scripts/create-topics.sh" > /dev/null
"$ROOT/scripts/write-environment.sh" "$DIR" > /dev/null
"${COMPOSE[@]}" run --rm --no-deps --name collector-filler -e FILL_COUNT="$FILL_COUNT" \
  -e MAIN_CLASS=com.example.mvno.collector.tools.RatedEventFiller collector > "$DIR/filler.log" 2>&1
grep "Filled" "$DIR/filler.log" | cut -c1-200
"${COMPOSE[@]}" rm -sf collector > /dev/null 2>&1 || true
"${COMPOSE[@]}" up -d --no-deps collector
docker wait collector > /dev/null
docker logs collector > "$DIR/collector.log" 2>&1
"${COMPOSE[@]}" rm -f collector > /dev/null
# Full seconds of the drain only: drop the first and the last second with records.
awk -F, 'NR > 1 && $5 > 0 {print $5}' "$DIR/timeseries.csv" | sed '1d;$d' | sort -n | awk '
  {v[NR] = $1; s += $1} END {
    if (NR == 0) {print "no full seconds"; exit}
    printf "drain: %d full seconds, mean %.0f, median %d, min %d, max %d rated events/s\n",
      NR, s / NR, v[int((NR + 1) / 2)], v[1], v[NR]}' | tee "$DIR/drain.txt"
jq '{lost: .events.lost, duplicates: .events.duplicates, endState}' "$DIR/summary.json"

if [[ -n "$OPEN_LOOP_SCENARIO" ]]; then
  echo "== Open-loop confirmation: $OPEN_LOOP_SCENARIO"
  export RUN_PATH="measurements/$LABEL-openloop/baseline/run"
  DIR="$ROOT/results/$RUN_PATH"
  mkdir -p "$DIR"
  cp "$OPEN_LOOP_SCENARIO" "$DIR/scenario.yaml"
  export SCENARIO_FILE="/results/$RUN_PATH/scenario.yaml"
  "$ROOT/scripts/create-topics.sh" > /dev/null
  "$ROOT/scripts/write-environment.sh" "$DIR" > /dev/null
  "${COMPOSE[@]}" rm -sf collector pipeline-baseline > /dev/null 2>&1 || true
  "${COMPOSE[@]}" up -d --no-deps pipeline-baseline collector
  set +e
  "${COMPOSE[@]}" run --rm --no-deps --name generator generator > "$DIR/generator.log" 2>&1
  set -e
  docker wait collector > /dev/null
  docker logs collector > "$DIR/collector.log" 2>&1
  "${COMPOSE[@]}" stop pipeline-baseline > /dev/null
  docker logs pipeline-baseline > "$DIR/pipeline.log" 2>&1
  "${COMPOSE[@]}" rm -f collector pipeline-baseline > /dev/null
  jq '{valid, invalidReasons, collector: (.collector | {valid, maxRecordsBehind, maxBehindMillis, violatingSeconds,
       batchP999Ms: (.batchTimeAtPercentileMicros / 1000), batchMaxMs: (.batchTime.maxMicros / 1000)}),
       generator: .generator.valid, lost: .events.lost, duplicates: .events.duplicates,
       throughput, latencyP99Ms: (.latency.p99Micros / 1000)}' "$DIR/summary.json"
fi
