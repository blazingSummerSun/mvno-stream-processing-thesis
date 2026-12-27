#!/usr/bin/env bash
# Writes <run-dir>/environment.json: machine, Docker VM resources and disk, the resolved compose configuration of every
# service (cpuset, cpus, mem_limit, JAVA_OPTS, ...), and image id + JDK of every experiment image. The collector embeds
# it in summary.json. Usage: scripts/write-environment.sh <run-dir> [variant]   (requires jq; run with infra up)
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
RUN_DIR="$1"
variant="${2:-baseline}"
COMPOSE=(docker compose -f "$ROOT/infra/docker-compose.yml" --profile experiment --profile "$variant")
mkdir -p "$RUN_DIR"

if [[ "$(uname)" == "Darwin" ]]; then
  host=$(jq -n --arg os "macOS $(sw_vers -productVersion)" --arg model "$(sysctl -n hw.model)" \
    --arg cpu "$(sysctl -n machdep.cpu.brand_string)" --argjson cores "$(sysctl -n hw.ncpu)" \
    --argjson perfCores "$(sysctl -n hw.perflevel0.physicalcpu 2>/dev/null || echo null)" \
    --argjson efficiencyCores "$(sysctl -n hw.perflevel1.physicalcpu 2>/dev/null || echo null)" \
    --argjson memoryBytes "$(sysctl -n hw.memsize)" \
    '{os: $os, model: $model, cpu: $cpu, cores: $cores, performanceCores: $perfCores,
      efficiencyCores: $efficiencyCores, memoryBytes: $memoryBytes}')
else
  host=$(jq -n --arg os "$(uname -sr)" --arg cpu "$(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2- | xargs)" \
    --argjson cores "$(nproc)" --argjson memoryBytes "$(awk '/MemTotal/ {print $2 * 1024}' /proc/meminfo)" \
    '{os: $os, cpu: $cpu, cores: $cores, memoryBytes: $memoryBytes}')
fi

docker_info=$(docker info --format '{{json .}}' | jq '{ServerVersion, OperatingSystem, KernelVersion, NCPU, MemTotal}')
disk=$(docker exec kafka df -Pk /var/lib/kafka/data | awk 'NR == 2 {printf "{\"totalKiB\": %s, \"freeKiB\": %s}", $2, $4}')
services=$("${COMPOSE[@]}" config --format json | jq '.services')

images='{}'
for service in generator collector "pipeline-$variant"; do
  image="mvno/$service:dev"
  if docker image inspect "$image" >/dev/null 2>&1; then
    id=$(docker image inspect --format '{{.Id}}' "$image")
    jdk=$(docker run --rm --entrypoint sh "$image" -c 'echo "$JAVA_VERSION"')
    images=$(jq --arg s "$service" --arg id "$id" --arg jdk "$jdk" '. + {($s): {id: $id, jdk: $jdk}}' <<< "$images")
  fi
done

jq -n --arg writtenAt "$(date -u +%Y-%m-%dT%H:%M:%SZ)" --argjson host "$host" --argjson docker "$docker_info" \
  --argjson brokerDisk "$disk" --argjson services "$services" --argjson images "$images" \
  '{writtenAt: $writtenAt, host: $host, docker: $docker, brokerDisk: $brokerDisk, images: $images,
    services: $services}' > "$RUN_DIR/environment.json"
echo "wrote $RUN_DIR/environment.json"
