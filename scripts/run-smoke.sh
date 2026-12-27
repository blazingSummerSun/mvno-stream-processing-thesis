#!/usr/bin/env bash
# End-to-end smoke run: generator -> selected pipeline -> collector, all in containers against the infra broker.
# Development runs use overrides and write to
# results/smoke/..., and summary.json says measurementRun=false, so it can never be mixed up with a measurement run.
#
# Usage: scripts/run-smoke.sh [scenario] [rate-scale] [baseline|vthreads] (defaults: short-bursts 0.1 baseline)
#        scripts/run-smoke.sh --full-ramp  (Phase 4, requires jq)
# Exit code: 0 = valid run without lost or duplicated events, 1 = anything else.
set -euo pipefail

# Smoke settings, pinned by generator/src/test/java/.../SmokeRunTest: seed 34 gives one complete burst after the
# warm-up of short-bursts within 3 minutes.
SMOKE_SEED=34
SMOKE_DURATION=PT3M
SMOKE_WARMUP=PT30S

if [[ "${1:-}" == --full-ramp ]]; then
  [[ $# == 1 ]] || { echo "--full-ramp takes no additional arguments" >&2; exit 1; }
  SCENARIO=steady-ramp
  VARIANT=vthreads
  export GEN_RATE_SCALE=0.1 GEN_SEED="" GEN_DURATION="" GEN_WARMUP=""
else
  SCENARIO="${1:-short-bursts}"
  VARIANT="${3:-baseline}"
  export GEN_RATE_SCALE="${2:-0.1}" GEN_SEED="$SMOKE_SEED" GEN_DURATION="$SMOKE_DURATION" GEN_WARMUP="$SMOKE_WARMUP"
fi
case "$VARIANT" in
  baseline) export COLLECTOR_EXPECT_AGGREGATES=false COLLECTOR_PIPELINE_METRICS_URLS="" ;;
  vthreads) export COLLECTOR_EXPECT_AGGREGATES=true COLLECTOR_PIPELINE_METRICS_URLS=http://pipeline:8080/metrics ;;
  *) echo "Unknown pipeline: $VARIANT" >&2; exit 1 ;;
esac
PIPELINE="pipeline-$VARIANT"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
COMPOSE=(docker compose -f "$ROOT/infra/docker-compose.yml" --profile experiment --profile "$VARIANT")

RUN_ID="$(date -u +%Y%m%d-%H%M%S)"
export RUN_PATH="smoke/$SCENARIO/$VARIANT/$RUN_ID"
export SCENARIO_FILE="/scenarios/$SCENARIO.yaml"
export GEN_SINK=kafka
GIT_COMMIT="$(git -C "$ROOT" rev-parse HEAD)$(git -C "$ROOT" diff --quiet HEAD || echo "-dirty")"
export GIT_COMMIT
RUN_DIR="$ROOT/results/$RUN_PATH"

step() { echo; echo "== $*"; }

step "Build distributions and images"
"$ROOT/gradlew" -q -p "$ROOT" :generator:installDist :collector:installDist ":$PIPELINE:installDist"
"$ROOT/gradlew" -q -p "$ROOT" --stop >/dev/null
"${COMPOSE[@]}" build --quiet

step "Infrastructure"
"${COMPOSE[@]}" up -d --wait kafka prometheus grafana
"${COMPOSE[@]}" rm -sf generator collector "$PIPELINE" >/dev/null 2>&1 || true

step "Topics"
"$ROOT/scripts/create-topics.sh"

step "Estimated volume"
estimate=$("${COMPOSE[@]}" run --rm --no-deps generator --estimate | grep '^ESTIMATE')
echo "$estimate"
input_bytes=$(sed -E 's/.*inputBytes=([0-9]+).*/\1/' <<< "$estimate")
rated_bytes=$(sed -E 's/.*ratedBytes=([0-9]+).*/\1/' <<< "$estimate")
eval "$(grep -E '^TOPIC_(RETENTION_BYTES|INPUT_PARTITIONS|OUTPUT_PARTITIONS)=' "$ROOT/infra/.env")"
free_bytes=$(( $(docker exec kafka df -Pk /var/lib/kafka/data | awk 'NR == 2 {print $4}') * 1024 ))
if (( input_bytes > TOPIC_RETENTION_BYTES * TOPIC_INPUT_PARTITIONS || rated_bytes > TOPIC_RETENTION_BYTES * TOPIC_OUTPUT_PARTITIONS )); then
  echo "WARNING: estimated volume exceeds the retention cap (retention.bytes x partitions); data may be deleted"
fi
if (( input_bytes + rated_bytes > free_bytes )); then
  echo "WARNING: estimated volume ($(( (input_bytes + rated_bytes) / 1048576 )) MiB) exceeds the free disk ($(( free_bytes / 1048576 )) MiB)"
fi

step "Environment -> $RUN_DIR"
mkdir -p "$RUN_DIR"
cp "$ROOT/scenarios/$SCENARIO.yaml" "$RUN_DIR/scenario.yaml"
"$ROOT/scripts/write-environment.sh" "$RUN_DIR" "$VARIANT"

step "Start $PIPELINE and collector"
"${COMPOSE[@]}" up -d --no-deps "$PIPELINE" collector

step "Run generator ($SCENARIO, seed ${GEN_SEED:-from YAML}, duration ${GEN_DURATION:-from YAML}, warm-up ${GEN_WARMUP:-from YAML}, rate x $GEN_RATE_SCALE)"
set +e
"${COMPOSE[@]}" run --rm --no-deps --name generator generator > "$RUN_DIR/generator.log" 2>&1
generator_exit=$?
set -e
grep -E "Wrote|INVALID|Exception" "$RUN_DIR/generator.log" || true
echo "generator exit code $generator_exit (0 = valid, 2 = invalid)"

step "Wait for the collector"
collector_exit=$(docker wait collector)
docker logs collector > "$RUN_DIR/collector.log" 2>&1
"${COMPOSE[@]}" stop "$PIPELINE" >/dev/null
docker logs "$PIPELINE" > "$RUN_DIR/pipeline.log" 2>&1
"${COMPOSE[@]}" rm -f collector "$PIPELINE" >/dev/null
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

if [[ "${1:-}" == --full-ramp ]]; then
  jq -e '.scenario == "steady-ramp" and .seed == 1001 and .rateScale == 0.1
         and .overrides == {"GEN_RATE_SCALE":"0.1"} and .partitions == 12
         and .plannedEndMicros - .startEpochMicros == 1200000000
         and .warmUpEndMicros - .startEpochMicros == 120000000' "$RUN_DIR/run-plan.json" >/dev/null ||
    { echo "Unexpected full ramp parameters" >&2; exit 1; }
fi
[[ "$generator_exit" == 0 && "$collector_exit" == 0 ]]
jq -e '.valid and .events.lost == 0 and .events.duplicates == 0' "$summary" >/dev/null
if [[ "$VARIANT" == vthreads ]]; then
  jq -e --slurpfile plan "$RUN_DIR/run-plan.json" '
    .endState == "DONE" and .measurementRun == false and .generator.valid and .collector.valid
    and .events.unexpected == 0 and .events.flushEventsReceived == $plan[0].partitions
    and .events.deadLettersMatch and .events.ratingMatches
    and .aggregates.status == "MATCH" and .aggregates.lateDropped == 0' "$summary" >/dev/null
fi
