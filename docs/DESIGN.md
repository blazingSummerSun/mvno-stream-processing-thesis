# Design specification

Experimental code for the bachelor thesis *"Comparative Analysis of Stream Processing Architectures for
Telecom Traffic on the JVM Under Bursty Load"*. This document is the single source of truth for the
experiment design. Chapter 3 of the thesis ("Design and Methodology") will be written from it, so every
decision and its reason should be recorded here.

## 1. Goal of the code

Measure, on one machine with fixed resource limits, how three JVM architectures behave on the same
telecom-like event stream:

| Variant | Module | Flow control | Delivery guarantee | State |
|---|---|---|---|---|
| Kafka Streams | `pipeline-kafka-streams` | pulls from broker at own pace | exactly-once v2 | RocksDB + changelog topics |
| Pekko Streams | `pipeline-pekko` | Reactive Streams demand, bounded buffers | at-least-once (commit after produce) | in memory |
| Virtual threads | `pipeline-vthreads` | explicit limit (`maxInFlight`), configurable | at-least-once (commit after produce) | in memory |

Research questions the code must answer (from the thesis):

- RQ1: maximum sustainable throughput with p99 latency within a target, steady load;
- RQ2: p99 latency, consumer lag, lost and duplicated events during bursts 2-10x capacity;
- RQ3: time back to baseline latency after a burst and after an instance restart;
- RQ4: CPU and memory per unit of throughput, and code size of each variant.

## 2. Architecture

```
 generator --> [cdr-events]  (12 partitions, key = msisdn)
                    |
          one pipeline variant at a time (1 or 2 instances, same consumer group)
                    |
        +-----------+-------------+------------------+
        v                         v                  v
 [rated-events]           [usage-aggregates]     [dead-letter]
        |                         |
        +------------> collector <+  --> results/ (HdrHistogram logs, CSV, summary.json)
                                     --> Prometheus --> Grafana
```

- Only one variant runs at a time. Topics are deleted and recreated before each run.
- Generator, collector and the pipeline run as separate containers. The pipeline container has fixed
  `cpus` and `mem_limit` (defaults: 2 CPUs, 2 GiB; configurable). Generator and collector must never be
  the bottleneck: the generator reports its own send lag, and a run is invalid if it falls behind schedule.

## 3. Event model (`common`)

`TrafficEvent` (one record per charging event):

| Field | Type | Notes |
|---|---|---|
| `eventId` | long | unique, monotonically increasing per generator run |
| `type` | enum `VOICE`, `SMS`, `DATA` | mix configurable, e.g. 30/40/30 |
| `msisdn` | string | subscriber number; Kafka key; ~100k-1M subscribers, Zipf-like popularity |
| `eventTime` | long (epoch micros) | when the usage happened |
| `scheduledSendTime` | long (epoch micros) | intended send time, used for latency |
| `durationSec` / `bytes` / `smsCount` | numbers | depending on type |
| `cellId`, `imsi`, ... | strings | realistic extra fields |
| `padding` | bytes | to reproduce the message size distribution |

- Codec: JSON via Jackson, one shared `EventCodec` used by all variants (Kafka `Serde`, Pekko and plain
  clients all wrap it). The choice is documented as a constant factor for all variants.
- Invalid events (configurable share, e.g. 0.5%) are generated on purpose to exercise validation.

### Processing steps (pure functions in `common`, no framework dependencies)

1. **Parse and validate**: decode, check required fields and ranges; invalid -> `dead-letter`.
2. **Enrich**: look up the subscriber's tariff plan in reference data. Reference data is generated
   deterministically from a seed and loaded in memory at startup by every variant (same data, same
   lookup class). Unknown subscriber -> `dead-letter`.
3. **Rate**: compute the cost of the event from the tariff (small, deterministic CPU work).
4. **Output rated event** to `rated-events` (one output record per valid input record; this topic is
   used for per-event latency).
5. **Aggregate**: per `msisdn`, tumbling event-time windows of 60 s (configurable), sums of duration,
   bytes, SMS count and cost; emitted to `usage-aggregates` when the window closes (watermark =
   max event time seen - allowed lateness, default 5 s). The aggregation function itself is in `common`;
   each variant keeps window state in its idiomatic way (Kafka Streams windowed store, in-memory maps in
   Pekko and virtual threads). The difference in state durability is part of what the thesis compares.

## 4. Generator (`generator`)

- **Open loop**: a scheduler computes the intended send time of every event from the rate function
  r(t) and sends it at that time, whether or not the system keeps up. `scheduledSendTime` is set to the
  intended time, never the actual one.
- **Arrival model**: Markov-modulated Poisson process (MMPP): the rate switches between levels
  (e.g. normal / peak / burst) according to a Markov chain; within a level, inter-arrival times are
  exponential. A deterministic profile (ramp, compressed daily curve) can be multiplied on top.
- **Message sizes**: sampled from a configurable distribution per event type.
- All randomness from a seed in the scenario file -> runs are reproducible.
- Reports to Prometheus: target rate, actual send rate, send lag (actual - scheduled).
- Writes `expected.json` at the end: number of events sent, number of valid events, expected totals per
  type (for loss checks).

## 5. Collector (`collector`)

- Consumes `rated-events` and `usage-aggregates` (read_committed, so Kafka Streams EOS is respected).
- Per-event latency = receive time - `scheduledSendTime` (event-time latency in the sense of
  Karimov et al.). Recorded in HdrHistogram, per run and per 1-s interval (time series).
- Duplicates: bitmap over `eventId` (e.g. RoaringBitmap); lost events = expected valid - distinct received.
- Writes to `results/<scenario>/<variant>/<run>/`: `latency.hlog`, `timeseries.csv`
  (1-s rate, p50/p99/max), `summary.json` (sustainable throughput, percentiles, lost, duplicates,
  recovery time).
- Recovery time = time from the end of a burst (or the restart) until the 1-s p99 stays below
  baseline p99 x 1.2 for 10 s (definition configurable, documented in the thesis).

## 6. Pipelines

### 6.1 Kafka Streams (`pipeline-kafka-streams`)

- DSL topology: `stream(cdr-events)` -> validate (branch to dead-letter) -> enrich -> rate ->
  `to(rated-events)`; `groupByKey().windowedBy(TimeWindows.ofSizeAndGrace(...))`
  `.aggregate(...)` -> `suppress(untilWindowCloses)` -> `to(usage-aggregates)`.
- `processing.guarantee=exactly_once_v2`; `num.stream.threads` configurable.

### 6.2 Pekko Streams (`pipeline-pekko`)

- `Consumer.committablePartitionedSource` (or `committableSource`) -> `mapAsync(parallelism)` for the
  processing steps -> `Producer.committableSink` (offsets committed after records are produced).
- Window aggregation in a stateful stage per partition; bounded buffers, overflow strategy
  `backpressure` by default (configurable for experiments).

### 6.3 Virtual threads (`pipeline-vthreads`)

- A poll loop with `KafkaConsumer`; for each poll batch, a `StructuredTaskScope` forks one subtask
  per partition (keeps per-key order), each subtask processes its records with plain blocking code and
  produces results; after the scope joins successfully, offsets are committed.
- `maxInFlight` (records or batches in progress) is a config option; `maxInFlight = unbounded` is a
  deliberate experimental mode that shows what happens without a limit.
- Window state: in-memory per partition, same aggregation function from `common`.
- Compiled and run with `--enable-preview` (JDK 25, JEP 505 API).

### Functional equivalence

A shared integration test (Testcontainers Kafka) sends one fixed input file through each variant and
checks that the set of rated events and the window aggregates are identical across variants. This test
backs the claim "functionally equivalent implementations" in the thesis.

## 7. Scenarios (`scenarios/*.yaml`)

| Scenario | Shape | Answers |
|---|---|---|
| `steady-ramp` | rate increases in steps until p99 target is broken | RQ1 |
| `daily-profile` | 24-hour curve compressed to e.g. 24 min, with evening peak | RQ2, RQ4 |
| `short-bursts` | MMPP bursts 2-10x the sustainable rate for 10-60 s | RQ2, RQ3 |
| `sustained-overload` | input above capacity for several minutes | RQ2, RQ3 |
| `instance-restart` | 2 instances; one is killed and restarted under load | RQ2, RQ3 |

Each scenario file: seed, duration, warm-up, rate function / MMPP parameters, event mix, message size
distribution, resource limits, p99 target.

## 8. Measurement protocol

- Each scenario x variant is repeated **at least 5 times**, every run in a fresh JVM and with fresh topics,
  after a warm-up period that is excluded from the results.
- Results are reported as medians with 95% confidence intervals (bootstrap) over runs.
- JVM flags (heap size, GC) are identical for all variants and recorded in `summary.json` together
  with the Git commit, JDK version and machine description.
- CPU and memory: container metrics (Docker / cAdvisor) and JVM metrics (Micrometer) via Prometheus.
- Code size: counted with `cloc` over each pipeline module only.
- `benchmarks-jmh`: microbenchmarks of the `common` processing steps only (to show they are not the
  bottleneck); not used to compare architectures.

## 9. Roadmap (one phase per agent session)

| Phase | Content | Done when |
|---|---|---|
| 0 | Multi-module Gradle skeleton (Java 25, no Spring/Kotlin), version catalog, `infra/docker-compose.yml` with Kafka, Prometheus, Grafana | `./gradlew build` passes, `docker compose up` starts Kafka |
| 1 | `common`: model, codec, validation, reference data, rating, window aggregation + unit tests | tests pass, JMH skeleton runs |
| 2 | `generator`: open-loop scheduler, MMPP, profiles from YAML, Prometheus metrics, `expected.json` | sends at target rate to Kafka, send lag visible |
| 3 | `collector`: latency (HdrHistogram), duplicates/loss, time series, `summary.json` | end-to-end smoke test with a trivial pass-through consumer |
| 4 | `pipeline-vthreads` + functional-equivalence test harness | first full run of `steady-ramp` (running prototype) |
| 5 | `pipeline-kafka-streams` | passes equivalence test |
| 6 | `pipeline-pekko` | passes equivalence test |
| 7 | `scripts/run-scenario.sh`, all 5 scenarios, restart scenario, Grafana dashboard | 1 run of every scenario x variant |
| 8 | Hardening: repeated runs, result aggregation (median, CI), README for reproducing | full benchmark campaign can be started with one command |

## 10. Decision log

Record every decision that affects the comparison here (date, decision, reason).

- 2026-12-10: Java 25 for all variants, no Kotlin and no Spring - the thesis compares JVM/Java concurrency
  models; frameworks would add identical but noisy overhead.
- 2026-12-10: all variants share one Kafka broker and topics; the comparison isolates in-application
  flow control.
- 2026-12-10 (Phase 0): library versions are fixed in `gradle/libs.versions.toml` (latest stable on this
  date). Kafka broker image `apache/kafka:4.4.0` = Kafka client / Streams version 4.4.0; Pekko Connectors
  Kafka 2.0.0 depends on the same `kafka-clients` 4.4.0, so all three variants use one client version.
- 2026-12-10 (Phase 0): Jackson 3 (`tools.jackson`, 3.3.0) for the shared codec - current major line;
  the codec is identical for all variants, so the choice is a constant factor.
- 2026-12-10 (Phase 0): Pekko is used through its Scala 3 artifacts (`_3`); only the Java DSL is used.
- 2026-12-10 (Phase 0): broker runs with `auto.create.topics.enable=false` and no volume; topics are
  created explicitly (same partitions/config for every variant) before each run.
- 2026-12-10 (Phase 0): shared Gradle build logic lives in `buildSrc` convention plugins
  (`mvno.java-conventions`, `mvno.java-application`); `--enable-preview` is set only in
  `pipeline-vthreads/build.gradle.kts` (compile, test, run).
