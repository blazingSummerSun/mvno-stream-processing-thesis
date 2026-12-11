#!/usr/bin/env bash
# Measures the generator capacity inside its container (same image, CPU set and memory as in experiments).
# Usage: scripts/measure-generator.sh <scenario.yaml> <label> [kafka|null]
# Output: results/measurements/<label>/ (scenario.yaml, generator.log, expected.json, run-plan.json, steps.txt).
# Fresh topics before each run. The per-step summary (steps.txt) skips t < 10 s and the first 2 s after each change.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
SCENARIO="$1"
LABEL="$2"
export GEN_SINK="${3:-kafka}"
COMPOSE=(docker compose -f "$ROOT/infra/docker-compose.yml" --profile experiment)

export RUN_PATH="measurements/$LABEL"
DIR="$ROOT/results/$RUN_PATH"
mkdir -p "$DIR"
cp "$SCENARIO" "$DIR/scenario.yaml"
export SCENARIO_FILE="/results/$RUN_PATH/scenario.yaml"

"$ROOT/gradlew" -q -p "$ROOT" :generator:installDist
"$ROOT/gradlew" -q -p "$ROOT" --stop >/dev/null   # free the daemon's memory for the measurement
"${COMPOSE[@]}" build --quiet generator
"${COMPOSE[@]}" up -d --wait kafka
"$ROOT/scripts/create-topics.sh" > /dev/null
"$ROOT/scripts/write-environment.sh" "$DIR" > /dev/null
set +e
"${COMPOSE[@]}" run --rm --no-deps --name generator generator > "$DIR/generator.log" 2>&1
code=$?
set -e
python3 "$ROOT/scripts/summarize-generator-log.py" "$DIR/generator.log" | tee "$DIR/steps.txt"
grep -E "Wrote expected|INVALID" "$DIR/generator.log" | cut -c1-300 || true
echo "exit code $code (0 = valid, 2 = invalid)"
