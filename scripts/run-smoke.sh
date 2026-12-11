#!/usr/bin/env bash
# End-to-end smoke run: generator -> pipeline-baseline -> collector, all in containers against the infra broker.
# A shortened run with overrides (fixed seed with one burst, short duration, low rate). It always writes to
# results/smoke/..., and summary.json says measurementRun=false, so it can never be mixed up with a measurement run.
#
# Usage: scripts/run-smoke.sh [scenario] [rate-scale]        (defaults: short-bursts 0.1; requires jq)
# Exit code: 0 = valid run without lost or duplicated events, 1 = anything else.
set -euo pipefail

# Smoke settings, pinned by generator/src/test/java/.../SmokeRunTest: seed 34 gives one complete burst after the
# warm-up of short-bursts within 3 minutes.
SMOKE_SEED=34
SMOKE_DURATION=PT3M
SMOKE_WARMUP=PT30S

SCENARIO="${1:-short-bursts}"
RATE_SCALE="${2:-0.1}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
COMPOSE=(docker compose -f "$ROOT/infra/docker-compose.yml" --profile experiment --profile baseline)

RUN_ID="$(date -u +%Y%m%d-%H%M%S)"
export RUN_PATH="smoke/$SCENARIO/baseline/$RUN_ID"
export SCENARIO_FILE="/scenarios/$SCENARIO.yaml"
export GEN_SEED="$SMOKE_SEED" GEN_DURATION="$SMOKE_DURATION" GEN_WARMUP="$SMOKE_WARMUP" GEN_RATE_SCALE="$RATE_SCALE"
export COLLECTOR_EXPECT_AGGREGATES=false          # the baseline has no windows
GIT_COMMIT="$(git -C "$ROOT" rev-parse HEAD)$(git -C "$ROOT" diff --quiet HEAD || echo "-dirty")"
export GIT_COMMIT
RUN_DIR="$ROOT/results/$RUN_PATH"

step() { echo; echo "== $*"; }

step "Build distributions and images"
"$ROOT/gradlew" -q -p "$ROOT" :generator:installDist :collector:installDist :pipeline-baseline:installDist
"${COMPOSE[@]}" build --quiet

step "Infrastructure"
"${COMPOSE[@]}" up -d --wait kafka prometheus grafana
"${COMPOSE[@]}" rm -sf generator collector pipeline-baseline >/dev/null 2>&1 || true

step "Topics"
"$ROOT/scripts/create-topics.sh"

step "Estimated volume"
estimate=$("${COMPOSE[@]}" run --rm --no-deps generator --estimate | grep '^ESTIMATE')
echo "$estimate"
input_bytes=$(sed -E 's/.*inputBytes=([0-9]+).*/\1/' <<< "$estimate")
rated_bytes=$(sed -E 's/.*ratedBytes=([0-9]+).*/\1/' <<< "$estimate")
# shellcheck disable=SC1091
source <(grep -E '^TOPIC_(RETENTION_BYTES|INPUT_PARTITIONS|OUTPUT_PARTITIONS)=' "$ROOT/infra/.env")
free_bytes=$(( $(docker exec kafka df -Pk /var/lib/kafka/data | awk 'NR == 2 {print $4}') * 1024 ))
if (( input_bytes > TOPIC_RETENTION_BYTES * TOPIC_INPUT_PARTITIONS || rated_bytes > TOPIC_RETENTION_BYTES * TOPIC_OUTPUT_PARTITIONS )); then
  echo "WARNING: estimated volume exceeds the retention cap (retention.bytes x partitions); data may be deleted"
fi
if (( input_bytes + rated_bytes > free_bytes )); then
  echo "WARNING: estimated volume ($(( (input_bytes + rated_bytes) / 1048576 )) MiB) exceeds the free disk ($(( free_bytes / 1048576 )) MiB)"
fi

step "Environment -> $RUN_DIR"
mkdir -p "$RUN_DIR"
"$ROOT/scripts/write-environment.sh" "$RUN_DIR"

step "Start pipeline-baseline and collector"
"${COMPOSE[@]}" up -d --no-deps pipeline-baseline collector

step "Run generator ($SCENARIO, seed $GEN_SEED, $GEN_DURATION, warm-up $GEN_WARMUP, rate x $GEN_RATE_SCALE)"
set +e
"${COMPOSE[@]}" run --rm --no-deps --name generator generator > "$RUN_DIR/generator.log" 2>&1
generator_exit=$?
set -e
grep -E "Wrote|INVALID|Exception" "$RUN_DIR/generator.log" || true
echo "generator exit code $generator_exit (0 = valid, 2 = invalid)"

step "Wait for the collector"
collector_exit=$(docker wait collector)
docker logs collector > "$RUN_DIR/collector.log" 2>&1
"${COMPOSE[@]}" stop pipeline-baseline >/dev/null
docker logs pipeline-baseline > "$RUN_DIR/pipeline.log" 2>&1
"${COMPOSE[@]}" rm -f collector pipeline-baseline >/dev/null
echo "collector exit code $collector_exit (0 = valid, 2 = invalid)"

step "Summary ($RUN_DIR/summary.json)"
summary="$RUN_DIR/summary.json"
[[ -f "$summary" ]] || { echo "no summary.json" >&2; exit 1; }
jq '{valid, invalidReasons, measurementRun, overrides, endState,
     latencyMs: (.latency | {count, p50: (.p50Micros / 1000), p99: (.p99Micros / 1000),
                             p999: (.p999Micros / 1000), max: (.maxMicros / 1000)}),
     throughput,
     events: (.events | {expectedValid, receivedDistinct, lost, duplicates, unexpected, flushEventsReceived,
                         deadLettersMatch, ratingMatches}),
     aggregates: .aggregates.status,
     recovery: (.recovery | {baselineP99Ms: ((.baselineP99Micros // 0) / 1000),
                             recoveries: [.recoveries[] | {reference, status, recoveryMillis}]}),
     collector: (.collector | {valid, maxRecordsBehind, maxBehindMillis,
                               batchP999Ms: (.batchTimeAtPercentileMicros / 1000)}),
     retention: .retention.ok,
     generator: (.generator | {valid, sendLagP999Us: .sendLagAfterWarmUp.p999Micros})}' "$summary"
ls "$RUN_DIR"

jq -e '.valid and .events.lost == 0 and .events.duplicates == 0' "$summary" >/dev/null
