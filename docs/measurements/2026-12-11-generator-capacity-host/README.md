# Generator capacity, generator on the host (2026-12-11, Phase 2)

Raw data behind `docs/DESIGN.md` §4.10. Generator on the macOS host (JDK 25), broker `apache/kafka:4.4.0` in
Docker Desktop (infra compose, 12 partitions). The absolute paths inside the logs point to the temporary
working directory where the runs were made. The scenario files used are copied here.

Summaries were made with `steps.py` (30-s steps) and `steps2.py` (any step length; skips t < 10 s and the first
2 s after each rate change): `python3 steps2.py <log>`.

| File | Setup | DESIGN §4.10 |
|---|---|---|
| `capacity-linger1.log`, `capacity-linger1/expected.json` | G1 (default GC), Kafka, `linger.ms=1`, `scenarios/generator-capacity.yaml` (30-s steps) | row "G1 (default GC), Kafka, linger 1, 30-s steps" |
| `capacity-zgc-linger1.log`, `capacity-zgc-linger1/expected.json` | ZGC, Kafka, `linger.ms=1`, 30-s steps | first ZGC check (not in the table; superseded by the 20-s runs below) |
| `capacity-null.log` | ZGC, `GEN_SINK=null`, 30-s steps; stopped by hand after 48 s | not used (superseded by `short-null`) |
| `gc-null.log` | ZGC GC log (`-Xlog:gc`) of a null-sink run | evidence for "no allocation stalls" |
| `generator-capacity-linger5.yaml` | 30-s step scenario with `linger.ms=5` (prepared, not used for the table) | - |
| `capacity-short.yaml` + `short-null.log`, `short-null/` | ZGC, no Kafka (`GEN_SINK=null`), 20-s steps | row "ZGC, no Kafka" |
| `capacity-short-l1.yaml` + `short-l1.log`, `short-l1/` | ZGC, Kafka, `linger.ms=1`, 20-s steps | row "ZGC, Kafka, linger 1" |
| `capacity-short-l5.yaml` + `short-l5.log`, `short-l5/` | ZGC, Kafka, `linger.ms=5`, 20-s steps | row "ZGC, Kafka, linger 5" |
| `confirm-100k.yaml` + `confirm-100k.log`, `confirm-100k/` | ZGC, Kafka, linger 5, constant 100k/s, 90 s, 15 s warm-up | "100k/s: valid" |
| `confirm-150k.yaml` + `confirm-150k.log`, `confirm-150k/` | same at 150k/s | "150k/s: invalid" |
