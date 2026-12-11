#!/usr/bin/env bash
# Deletes and recreates the experiment topics with fixed, identical settings for every variant.
# Run before every run, with no pipeline or collector running (their consumer groups are deleted too,
# otherwise old committed offsets would point past the end of the new, empty log).
#
# Settings come from infra/.env (overridable by environment variables of the same name):
#   TOPIC_INPUT_PARTITIONS (12), TOPIC_OUTPUT_PARTITIONS (12), TOPIC_DEAD_LETTER_PARTITIONS (1),
#   TOPIC_RETENTION_MS, TOPIC_RETENTION_BYTES (per partition), TOPIC_SEGMENT_BYTES.
# Disk use is bounded by recreating the topics before every run; retention is only a hard cap and must be
# longer than a run, otherwise unconsumed input would be deleted and counted as lost (see DESIGN.md 2.1).
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
ENV_FILE="$ROOT/infra/.env"
# Values already set in the environment win over infra/.env.
while IFS='=' read -r key value; do
  [[ -z "$key" || "$key" == \#* ]] && continue
  [[ -z "${!key:-}" ]] && export "$key=$value"
done < "$ENV_FILE"

BROKER_CONTAINER="${BROKER_CONTAINER:-kafka}"
BOOTSTRAP="kafka:9092"
LOG_DIR="/var/lib/kafka/data"
INPUT_TOPIC="cdr-events"
OUTPUT_TOPICS=(rated-events usage-aggregates)
DEAD_LETTER_TOPIC="dead-letter"

kafka() {
  local tool="$1"; shift
  docker exec "$BROKER_CONTAINER" "/opt/kafka/bin/$tool" --bootstrap-server "$BOOTSTRAP" "$@"
}

echo "== Deleting consumer groups"
for group in $(kafka kafka-consumer-groups.sh --list 2>/dev/null); do
  kafka kafka-consumer-groups.sh --delete --group "$group" >/dev/null
  echo "deleted group $group"
done

echo "== Deleting topics"
to_delete=()
for topic in $(kafka kafka-topics.sh --list); do
  case "$topic" in
    "$INPUT_TOPIC"|"$DEAD_LETTER_TOPIC"|rated-events|usage-aggregates|*-changelog|*-repartition)
      to_delete+=("$topic") ;;
  esac
done
for topic in "${to_delete[@]+"${to_delete[@]}"}"; do
  kafka kafka-topics.sh --delete --topic "$topic"
  echo "deleted $topic"
done
# Deletion is asynchronous: wait until the broker no longer lists any of the deleted topics.
for _ in $(seq 1 60); do
  listed=$(kafka kafka-topics.sh --list)
  remaining=0
  for topic in "${to_delete[@]+"${to_delete[@]}"}"; do
    grep -qxF "$topic" <<< "$listed" && remaining=$((remaining + 1))
  done
  [[ $remaining -eq 0 ]] && break
  sleep 1
done
[[ $remaining -eq 0 ]] || { echo "topics still present after 60 s" >&2; exit 1; }

common_config=(--config "retention.ms=$TOPIC_RETENTION_MS"
               --config "retention.bytes=$TOPIC_RETENTION_BYTES"
               --config "segment.bytes=$TOPIC_SEGMENT_BYTES")
# Output topics: the broker stamps records with its append time, so the collector can measure how long a record
# waited for it (informational, see DESIGN.md 5). Nothing downstream uses the output record timestamps.
append_time=(--config "message.timestamp.type=LogAppendTime")

create() {
  local topic="$1" partitions="$2"; shift 2
  # Retries cover the short window in which a just-deleted topic name is still reserved.
  for _ in $(seq 1 30); do
    if kafka kafka-topics.sh --create --topic "$topic" --partitions "$partitions" --replication-factor 1 \
        "${common_config[@]}" "$@" >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  echo "cannot create $topic" >&2
  exit 1
}

echo "== Creating topics"
create "$INPUT_TOPIC" "$TOPIC_INPUT_PARTITIONS"
for topic in "${OUTPUT_TOPICS[@]}"; do
  create "$topic" "$TOPIC_OUTPUT_PARTITIONS" "${append_time[@]}"
done
create "$DEAD_LETTER_TOPIC" "$TOPIC_DEAD_LETTER_PARTITIONS" "${append_time[@]}"

for topic in "$INPUT_TOPIC" "${OUTPUT_TOPICS[@]}" "$DEAD_LETTER_TOPIC"; do
  kafka kafka-topics.sh --describe --topic "$topic" | awk 'NR == 1'
done

total_cap=$(( TOPIC_RETENTION_BYTES * TOPIC_INPUT_PARTITIONS ))
free_kb=$(docker exec "$BROKER_CONTAINER" df -Pk "$LOG_DIR" | awk 'NR==2 {print $4}')
echo "== Retention cap per topic (input): $(( total_cap / 1024 / 1024 )) MiB; free disk in broker log dir: $(( free_kb / 1024 )) MiB"
