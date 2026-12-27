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
| Virtual threads | `pipeline-vthreads` | one poll batch, configurable record limit | at-least-once (commit after produce) | in memory |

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
        |                         |                   |
        +-------------------------+-------------------+
                                  v
                              collector --> results/ (HdrHistogram logs, CSV, summary.json)
                                        --> Prometheus --> Grafana
```

- Only one variant runs at a time. Topics are deleted and recreated before each run.
- Generator, collector and the pipeline run as separate containers with fixed CPU sets and memory limits (§2.2).
  Generator and collector must never be the bottleneck: each checks itself (generator: send lag, §4.7;
  collector: records behind and batch processing time, §5.6), and a run is invalid if either falls behind.
- Generator and collector always run in containers of the same Docker VM, so they share one kernel clock
  (run clock, §4.4).
- The measurement protocol uses `pipeline-baseline` (§6.0) in every scenario as a reference for the latency
  of the shared broker, clients and processing steps.

### 2.1 Topics

Created by `scripts/create-topics.sh` before every run (settings in `infra/.env`, identical for all variants). The script
first deletes all consumer groups (old committed offsets would point past the end of the new log), the experiment topics
and any Kafka Streams internal topics (`*-changelog`, `*-repartition`).

| Topic | Partitions | Notes |
|---|---|---|
| `cdr-events` | 12 | key = msisdn; record timestamp = eventTime |
| `rated-events` | 12 | `message.timestamp.type=LogAppendTime` |
| `usage-aggregates` | 12 | `message.timestamp.type=LogAppendTime` |
| `dead-letter` | 1 | ~0.5 % of the volume, order irrelevant; `LogAppendTime` |

- Output topics use the broker's append time as record timestamp, so the collector can see how long a record waited
  in the topic before it read it (informational only, §5). Nothing downstream uses the output timestamps.
- Retention: `retention.ms` = 1 h, `retention.bytes` = 2 GiB per partition, `segment.bytes` = 128 MiB. Disk use is bounded by
  **recreating the topics before every run**, not by a short retention: a retention shorter than a run would delete input that a
  pipeline has not consumed yet during overload, which would look like lost events. The retention is only a hard cap, and the
  collector marks a run invalid if the log start offset of any partition of the four topics is above 0 at the end (data was
  deleted during the run).

### 2.2 Containers and resources

One image definition for every JVM process (`infra/docker/Dockerfile`): base `eclipse-temurin:25.0.5.1_2-jdk` (JDK, not
JRE, so that `jcmd`/JFR are available), the module's `installDist` output, `ENTRYPOINT java $JAVA_OPTS -cp ... $MAIN_CLASS`.
A Dockerfile instead of Jib: one short, visible file for all images; the JVM flags come only from `JAVA_OPTS` and are
therefore visible in `docker inspect` and in `summary.json`; no extra Gradle plugin whose Java 25 support would have to be
checked. Services in `infra/docker-compose.yml`: `generator` and `collector` (profile `experiment`), one service per
pipeline variant (profile = variant, network alias `pipeline`). All limits and JVM flags are in `infra/.env`:

| Service | cpuset | cpus | mem_limit | JVM |
|---|---|---|---|---|
| kafka | 0-2 | 3 | 3 GiB | heap 1 GiB |
| generator | 3-4 | 2 | 3 GiB | ZGC, 2 GiB heap, AlwaysPreTouch |
| collector | 5-6 | 2 | 1.5 GiB | ZGC, 1 GiB heap, AlwaysPreTouch |
| pipeline (every variant) | 7-8 | 2 | 2 GiB | G1, 1 GiB heap, AlwaysPreTouch (§6) |
| prometheus, grafana | 9 | - | 512 MiB each | - |

**Measurement machine (Phase 3):** MacBook Air M5 (`Mac17,3`, 10 cores = 4 performance + 6 efficiency), 16 GB,
macOS 26.6. Docker Desktop 29.10.1 with **10 vCPUs, 11.6 GiB memory** (`docker info`: 12 480 258 048 B) and a
**452 GiB virtual disk** (broker log directory, `df`). Every run records the same in `environment.json`.

Rules and threats to validity:
- **No other heavy applications during measurement runs** (IDE, browser, music): with 12 GB for Docker only ~4 GB remain for
  macOS. Observed on 2026-12-11 with IntelliJ, Chrome and Spotify open: 5.2 GB of 6 GB swap in use, and stalls
  of the generator of up to 1.8 s coincided with invalid diagnostic runs (§4.11). The capacity measurement scripts
  stop their Gradle daemon before measuring.
- Docker Desktop vCPUs are threads of the macOS host; macOS decides whether they run on performance or efficiency
  cores. The CPU sets separate the containers from each other inside the VM, but do not pin them to physical cores.
- The MacBook Air has no fan and throttles under sustained load (see notes for later phases, §9).

## 3. Event model (`common`)

`TrafficEvent` (one record per charging event):

| Field | Type | Notes |
|---|---|---|
| `eventId` | long | unique, monotonically increasing per generator run |
| `type` | enum `VOICE`, `SMS`, `DATA` | mix configurable, e.g. 30/40/30 |
| `msisdn` | string | subscriber number; Kafka key; ~100k-1M subscribers, Zipf-like popularity; `"999"` + 9-digit subscriber index |
| `eventTime` | long (epoch micros) | when the usage happened |
| `scheduledSendTime` | long (epoch micros) | intended send time, used for latency |
| `durationSec` / `bytes` / `smsCount` | numbers | depending on type |
| `cellId`, `imsi` | strings | realistic extra fields; `imsi` = `"00101"` + 10-digit index (test network) |
| `padding` | ASCII string | brings the *whole serialized message* to its target size (see below) |

The record is flat (one JSON schema for all types); only the usage field of the event's type is > 0.
Other records in `common.model`: `RatedEvent` (event ids, times, usage amounts, `tariffPlanId`, `costMicros`;
no padding), `UsageAggregate` (msisdn, window start/end, event count, sums), `DeadLetter` (`eventId` or 0,
`RejectReason`, detail, original payload in Base64). Money is a `long` in micro-units (exact, deterministic).

- Codec: JSON via Jackson 3, one shared `EventCodec` used by all variants. All mapper features that affect
  the format are set explicitly. The choice is documented as a constant factor for all variants.
- Message size: `EventCodec.padToSize(event, target)` sets `padding` = target - size of the message without
  padding, so the serialized message is exactly `target` bytes (empty padding if the rest is already larger).
- Kafka adapters: `common.kafka.JsonSerdes` (Kafka `Serializer`/`Deserializer` over `EventCodec`), with
  `kafka-clients` as `compileOnly` in `common`. All three variants use the same Kafka interfaces (Kafka Streams
  builds its `Serde` from them), so there is exactly one implementation.
- The input topic is consumed as raw `byte[]` by every variant; decoding is part of `EventProcessor`, so
  malformed input reaches `dead-letter` identically (no Kafka Streams deserialization exception handler).
- Invalid events (configurable share, e.g. 0.5%) are generated on purpose to exercise validation.

### Processing steps (pure functions in `common`, no framework dependencies)

Steps 1-3 are composed in one class, `EventProcessor.process(byte[]) -> Rated | Rejected(DeadLetter)`.
Pipelines only call it and route the result, so the order of steps and the dead-letter rules cannot differ.

1. **Parse and validate**: decode, check required fields and ranges; invalid -> `dead-letter` with a
   `RejectReason` (`MALFORMED_PAYLOAD`, `MISSING_FIELD`, `OUT_OF_RANGE`, `INCONSISTENT_USAGE`,
   `UNKNOWN_SUBSCRIBER`). The validator never reads the system clock.
2. **Enrich**: look up the subscriber's tariff plan in reference data. Reference data is generated
   deterministically from a seed and loaded in memory at startup by every variant (same data, same
   lookup class). Unknown subscriber -> `dead-letter`. `ReferenceDataConfig` = seed, subscriber count,
   tariff plan count, peak hours. Compact layout: msisdn/imsi follow from the subscriber index, only the plan
   of each subscriber is stored (`byte[]`), ~1 MB per million subscribers.
3. **Rate**: compute the cost of the event from the tariff (small, deterministic CPU work): voice per second
   (price per minute / 60, rounded up), SMS per message, data per started MiB, plus the plan's peak surcharge
   if `eventTime` falls into the configured peak hours (default 08:00-20:00 UTC). The `Rater` depends only on
   event fields, never on the system clock; the generator computes expected totals with the same `Rater`.
4. **Output rated event** to `rated-events` (one output record per valid input record; this topic is
   used for per-event latency).
5. **Aggregate**: per `msisdn`, tumbling event-time windows of 60 s (configurable), sums of duration,
   bytes, SMS count and cost; emitted to `usage-aggregates` when the window closes (watermark =
   max event time seen - allowed lateness, default 5 s). The aggregation function itself is in `common`;
   each variant keeps window state in its idiomatic way (Kafka Streams windowed store, in-memory maps in
   Pekko and virtual threads). The difference in state durability is part of what the thesis compares.
   Window semantics, identical in all variants (`common.window`):
   - windows are [start, start + size), aligned to the epoch; size and lateness are whole milliseconds
     (`WindowConfig`), so Kafka Streams' millisecond timestamps give the same decisions;
   - one shared `allowedLateness` setting = the Kafka Streams grace period;
   - watermark per input partition (= Kafka Streams stream time per task), advanced by rated events only;
     per event first advance the watermark, then check lateness (`WatermarkTracker`);
   - a window is closed when `windowEnd <= watermark`; a late event (its window closed) is still rated and
     written to `rated-events`, but dropped from aggregation and counted in the metric
     `pipeline.late.events.dropped` (`MetricNames.LATE_EVENTS_DROPPED`, same name in every variant), so the
     collector can account for it when checking aggregate totals.

## 4. Generator (`generator`)

- **Open loop**: a scheduler computes the intended send time of every event from the rate function
  r(t) and sends it at that time, whether or not the system keeps up. `scheduledSendTime` is set to the
  intended time, never the actual one.
- **Arrival model**: Markov-modulated Poisson process (MMPP): the rate switches between levels
  (e.g. normal / peak / burst) according to a Markov chain; within a level, inter-arrival times are
  exponential. A deterministic profile (steps, compressed daily curve) is multiplied on top.
- **Message sizes**: sampled from a configurable distribution per event type.
- All randomness from a seed in the scenario file -> runs are reproducible.
- Reports to Prometheus: target rate, actual send rate, send lag (actual - scheduled).
- Writes `expected.json` at the end (details below).

### 4.1 Scenario files (`scenarios/*.yaml`)

Read with Jackson YAML into records (`generator.scenario.Scenario`); unknown keys and inconsistent values are
errors at load time, and the fully resolved scenario (with defaults) is printed at startup.

| Section | Content | Default |
|---|---|---|
| `name`, `seed`, `duration`, `warmUp` | identity, seed of all randomness, run length, excluded warm-up | required |
| `rate.profile` | `constant {rate}`, `steps {steps: [{at, rate}]}`, `daily {period, peakRate, hourlyFactors[24]}` (linear between hour midpoints, cyclic) | required |
| `rate.mmpp` | `levels [{name, multiplier}]`, `transitionRates {from: {to: rate/s}}`; starts in the first level | one level x1 |
| `eventMix` | share per `EventType`, sums to 1 | required |
| `messageSize` | per type: `fixed {size}`, `uniform {min, max}`, `lognormal {median, sigma, min, max}`; size of the whole serialized message | required |
| `usage` | voice duration ~ Exp(mean), SMS count ~ U(1..max), data bytes ~ log-normal, number of cells | 120 s, 3, 2 MB / sigma 1, 10 000 |
| `eventTimeDelay` | eventTime = scheduledSendTime - U(min, max); `max` must be < `allowedLateness` | 0..1 s |
| `invalid` | `share` of invalid events, `weights` per `RejectReason` | 0.5 %, all equal |
| `subscribers` | `count`, `zipfExponent` | required (files use 0.6) |
| `referenceData` | `seed`, `tariffPlanCount`, `peakHours` (subscriber count from `subscribers`) | peak 08-20 UTC |
| `window` | `size`, `allowedLateness` (`WindowConfig`, shared with the pipelines) | required |
| `validity` | `sendLagPercentile`, `maxSendLag` | p99.9 <= 10 ms |
| `producer` | overrides of the generator's producer defaults | none |
| `run` | `instances`, `cpus`, `memory`, `p99Target`, `restartAt` for the run scripts (not used by the generator) | 1, 2, 2g, 500 ms |

Rates in the scenario files are absolute events/s. `GEN_RATE_SCALE` multiplies them (logged and written to
`expected.json`).

### 4.2 Arrival process

- The MMPP level path for the whole run is computed up front from its own random stream: holding time in
  level i ~ Exp(sum_j q_ij), next level j with probability q_ij / sum_j q_ij (`MmppPath`).
- Arrivals are a non-homogeneous Poisson process with intensity lambda(t) = profile(t) x multiplier(t),
  generated by **thinning** (Lewis-Shedler): within one MMPP segment candidates come from a Poisson process
  with the bound profile.maxRate x multiplier, and each is kept with probability lambda(t) / bound. Restarting at
  segment boundaries is exact (memoryless), and the method is exact for any profile shape (`ArrivalProcess`).
- One `SplittableRandom(seed)` is split, in a fixed order, into independent streams (MMPP, arrivals, event type,
  subscriber, cell, usage, delay, size, invalid). The same scenario gives a byte-identical event sequence
  (apart from the absolute times, which follow t0), and changing one feature does not shift the others.

### 4.3 Events

- Subscriber: Zipf popularity over subscriber indexes 1..count-1, P(k) ~ k^-s, exact inverse-CDF sampling
  (8 bytes per subscriber). **Index 0 is reserved for flush events** (`common.model.ControlEvents`).
- Message size: `EventCodec.padToSize(event, sampledSize)`.
- Invalid events (share p, reason by weight), one defect each: `MALFORMED_PAYLOAD` = the padded JSON truncated
  to half its length; `MISSING_FIELD` = empty `cellId`; `OUT_OF_RANGE` = usage one above the validator's
  maximum; `INCONSISTENT_USAGE` = a usage field of another type set; `UNKNOWN_SUBSCRIBER` = an msisdn with
  index >= subscriber count. `expected.json` counts what `EventProcessor` actually returns; a mismatch with the
  intended reason makes the run invalid.
- Kafka record: key = msisdn, value = serialized event, **record timestamp = eventTime in ms** (so Kafka
  Streams windows by the same time as the other variants), partition = murmur2(key) mod partitions,
  computed by the generator with the same formula as Kafka's default partitioner (so that it can report the
  load per partition and address flush events to each partition).

### 4.4 Timing (open loop)

- Two platform threads. The **event-building thread** builds, serializes and accounts each event (arrival ->
  `EventFactory` -> `padToSize` -> `encode` -> `EventProcessor` for `expected.json`) and passes chunks of
  1024 events through a bounded queue (64 chunks). The **sender thread** does no codec work.
- t0 is fixed `GEN_START_DELAY_MS` (default 2 s) after start-up, as a `System.nanoTime()` value and an epoch
  time taken together; the Kafka producer and the topic metadata are ready before t0. The intended time of
  an event is t0 + offset; `scheduledSendTime` = t0 epoch + offset. The schedule is absolute, so it cannot
  drift.
- Each tick the sender sends **every event that is due**. After a stall (GC pause, `send()` blocking on a full
  buffer, empty queue) it catches up in a burst. Events are never skipped or re-timed; the delay is visible
  as send lag.
- Waiting for the next event: `LockSupport.parkNanos(gap - spinThreshold)`, then busy-spin with
  `Thread.onSpinWait()` for the last `GEN_SPIN_THRESHOLD_US` (default 100 us). `parkNanos` alone overshoots
  by tens to hundreds of microseconds (OS timer slack), too coarse for gaps of 2-100 us at 10k-400k events/s.
  Spinning alone would waste a core at low rates. The sender is a platform thread: a spinning virtual thread
  would pin its carrier.
- Send lag = `System.nanoTime()` just before `producer.send()` minus the intended time, recorded per event
  (Micrometer timer with histogram; HdrHistogram for `expected.json`).
- **Run clock**: the generator writes t0 both as epoch time and as a `System.nanoTime()` value into `run-plan.json`
  (§4.7). The collector reads receive times on the same timeline, `t0 epoch + (System.nanoTime() - t0 nanoTime)`,
  so latency = receive time - `scheduledSendTime` uses one monotonic clock end to end. Generator and collector must
  therefore run on the same kernel (containers of one Docker VM, or both on one host); they always run in containers.
- Why not the wall clock: in the Docker Desktop VM the wall clock is corrected against the host in steps of ~2 ms every
  15-30 s (measured: wall - monotonic = -11 ms after 3 min). With "collector wall clock - scheduledSendTime", 85 % of
  the baseline latencies of the first smoke run (a few ms each) came out negative. `CLOCK_MONOTONIC` is shared by all
  containers of the VM (measured: reader - writer nanoTime across two containers >= 0.14 ms, never negative). Any
  negative latency makes a run invalid.

### 4.5 Producer

Defaults (logged at startup, overridable in the scenario's `producer:` section): `acks=all`,
`enable.idempotence=true` (generator retries cannot create duplicates, so every duplicate the collector
finds comes from the pipeline), `linger.ms=5` (measured choice, §4.10), `batch.size=131072`, `buffer.memory=256 MiB` (so `send()`
does not block during bursts), `compression.type=none`. The topic must exist (auto-create is off); its
partition count is read with the Admin client.

### 4.6 End of run: flush events

After the last scheduled event the generator sends **one flush event per partition** (explicit partition),
intended at the end of the run. A flush event is a valid SMS event of the reserved subscriber 0
(`ControlEvents.FLUSH_MSISDN = "999000000000"`, `cellId = "FLUSH"`), event ids after the last traffic event,
eventTime = end of the window that contains the newest traffic event + allowed lateness + 1 s (whole ms),
and scheduledSendTime = eventTime (the validator requires eventTime <= scheduledSendTime; at most ~66 s in
the future, below the broker's 1 h `log.message.timestamp.after.max.ms`).
- Flush events are rated by every variant, so they advance each partition's watermark past every traffic
  window: all windows close.
- **The collector recognises them by msisdn** (`ControlEvents.isFlush`) and drops them from latency, loss and
  duplicate counts. `expected.json` lists their event ids for inspection. A flush event's own window never
  closes (nothing comes after it), so it never appears in `usage-aggregates`.

### 4.7 Run files, `expected.json` and run validity

The generator writes into `GEN_OUTPUT_DIR` (in experiments the run directory `results/<scenario>/<variant>/<run>/`,
shared with the collector; default `results/generator/<scenario>-<timestamp>/`), every file atomically (temp + rename):
- `run-plan.json` **before t0** (`common.run.RunPlan`): scenario, seed, overrides, topic, partitions, t0 (epoch and
  monotonic), warm-up end, planned end, and the MMPP level path (segments). Bursts = consecutive segments outside the
  base level (the first level), from leaving it until returning to it.
- `valid-ids.bin` at the end: a serialized `Roaring64Bitmap` of the valid traffic event ids (exact loss detection).
- `expected.json` last (`common.run.ExpectedReport`). It contains:
- scenario, seed, rate scale, topic, partitions; t0, end, warm-up end (epoch us); first and last event id;
- events planned / sent / acked, producer errors; valid events; rejects per reason;
- per type: events, duration, bytes, SMS count, cost; total cost (all computed with the shared
  `EventProcessor` / `Rater`);
- `partitionLoad`: share of events per partition and its max/mean ratio;
- flush events; send-lag percentiles (after warm-up and whole run); the effective producer config;
- `overrides` (below).

The run is **invalid** (`valid: false`, reasons listed, exit code 2) if the configured send-lag percentile
after warm-up exceeds `maxSendLag`, any producer error occurred, not every event was sent and acknowledged,
or an invalid event was rejected for an unintended reason. Warm-up is excluded from the lag check, because
it also contains the generator's own JIT warm-up.

### 4.8 Configuration (environment)

`GEN_SCENARIO` (or first argument), `KAFKA_BOOTSTRAP_SERVERS` (`localhost:9094`), `GEN_TOPIC` (`cdr-events`),
`GEN_METRICS_PORT` (8080), `GEN_OUTPUT_DIR`, `GEN_RATE_SCALE` (1.0), `GEN_SPIN_THRESHOLD_US` (100),
`GEN_START_DELAY_MS` (2000), `GEN_SINK` (`kafka`; `null` acknowledges every event without sending, only for
measuring the generator itself). The generator prints all of them at startup. JVM flags of the generator:
`-XX:+UseZGC -Xms2g -Xmx2g -XX:+AlwaysPreTouch` (§4.10), in containers from `GENERATOR_JAVA_OPTS` in `infra/.env`
(the copy in `generator/build.gradle.kts` is for `./gradlew :generator:run`).

**Run overrides** for development and smoke runs: `GEN_DURATION`, `GEN_WARMUP`, `GEN_SEED`, and `GEN_RATE_SCALE` other
than 1. They are logged and written as `overrides` into `run-plan.json`, `expected.json` and `summary.json`; a run with
overrides has `measurementRun: false`, and `scripts/run-smoke.sh` writes only to `results/smoke/...`.

`--estimate [scenario]`: prints the data volume of a run without Kafka (exact event count from the same arrival process,
mean message sizes from the first 100 000 events); the run scripts compare it with the retention cap and the free disk.

### 4.9 Metrics (`/metrics`, JDK `HttpServer` + Micrometer Prometheus registry)

`generator_target_rate`, `generator_mmpp_level`, `generator_events_sent_total` (actual send rate =
`rate()` of it), `generator_events_acked_total`, `generator_send_rate` (last second),
`generator_send_lag_seconds` (histogram), `generator_send_lag_p99_seconds` / `_max_seconds` (last second),
`generator_producer_errors_total`, `generator_queue_depth`, `generator_queue_underruns_total`, plus JVM
metrics. A log line every second shows target / actual / acked rate and lag p50 / p99 / max.
Prometheus scrapes `generator:8080`, `collector:8080` and `pipeline:8080` in the compose network.

### 4.10 Measured host generator capacity (2026-12-11)

Machine: Apple M5 (10 cores), 16 GB, macOS (Darwin 25.6); broker `apache/kafka:4.4.0` in Docker Desktop on the
same machine (infra compose, 12 partitions); generator on the host, JDK 25, ZGC, 2 GiB heap. Load: mix
30/40/30, 400-2048 B messages (mean ~550 B), 0.5 % invalid, 1M subscribers, Zipf 0.6 (partition load
max/mean = 1.025). Scenario `generator-capacity.yaml` and shorter variants of it; the per-second log lines are
summarised as the worst 1-s p99 and max of the send lag, after the first 2 s of each step.
Raw logs, scenario files and `expected.json` of every run: `docs/measurements/2026-12-11-generator-capacity-host/`.

Cells: worst 1-s p99 / max send lag in the step.

| Setup | 50k/s | 100k/s | 150k/s | 200k/s | 300k/s |
|---|---|---|---|---|---|
| G1 (default GC), Kafka, linger 1, 30-s steps | 30 / 39 ms | 42 / 45 ms | 57 / 61 ms | 25 / 35 ms | saturated (~250k/s) |
| ZGC, no Kafka (`GEN_SINK=null`), 20-s steps | 0 / 0.3 ms | 0 / 0.3 ms | 0.02 / 2.0 ms | 0.02 / 0.7 ms | 17 / 19 ms (2 s), rate reached |
| ZGC, Kafka, linger 1, 20-s steps | 5.9 / 11 ms | 25 / 34 ms | 43 / 49 ms | 37 / 42 ms | saturated (~228k/s) |
| ZGC, Kafka, linger 5, 20-s steps | 0.3 / 2.1 ms | 6.0 / 9.5 ms | 5.0 / 7.7 ms | 23 / 27 ms | saturated (~259k/s) |

Constant-rate confirmation runs (90 s, 15 s warm-up, linger 5, fresh topic):
- **100k/s: valid**. Send lag after warm-up p50 0, p99 0.3 ms, p99.9 2.8 ms, max 24.7 ms (one second); all
  8,998,914 events acknowledged, 0 errors.
- 150k/s: invalid. p99 1.5 ms but p99.9 47 ms, max 93 ms; spikes every 10-20 s coincide with dips in the
  acknowledged rate, i.e. stalls of the co-located broker.

Conclusions:
- **The host generator sustained 100k events/s against the Docker broker within the validity rule.** This
  result applies to the host-generator setup. The container runs have their own validity check (§4.11).
- The generator alone (no Kafka) keeps the schedule up to 300k/s. Above 100k/s the limit is the producer and
  broker path on the same machine, not the generator.
- G1 young pauses (10-100 ms) stop the sender thread; with ZGC the GC is not visible in the send lag (no
  allocation stalls in the GC log).
- `linger.ms=1` sends very many small batches, which overloads the producer I/O thread and the broker, so the
  generator misses its schedule (lag > 10 ms) from 50k/s on. `linger.ms=5` keeps it.

### 4.11 Container generator diagnostics (2026-12-11)

`scripts/measure-generator.sh` builds the generator image, recreates the topics and saves the scenario,
environment, generator log, `expected.json` and per-step statistics under `results/measurements/<label>/`.
The 100k/s confirmation runs used a 90 s constant-rate scenario, 15 s warm-up and `linger.ms=5`. Each
acknowledged all 8,998,914 records, including 12 flush records, with zero producer errors. Every
container confirmation exceeded the post-warm-up send-lag p99.9 limit of 10 ms.

| Saved run suffix (prefix `gen-container-confirm-100k`) | Setup | Send-lag p99.9 after warm-up (ms) | Valid |
|---|---|---:|---|
| none | Default resource limits | 61.087 | false |
| `-diag` | Diagnostic repeat | 45.695 | false |
| `-3cpu` | Generator on 3 vCPUs | 67.775 | false |
| `-gclog` | JVM GC and safepoint logging | 82.367 | false |
| `-kafka10` | Broker on 10 vCPUs | 1505.279 | false |
| `-kafkamem8` | Broker memory limit of 8 GiB | 1833.983 | false |

In the rate-step diagnostics (`gen-container-null-steps`, `gen-container-kafka-steps`), the 100k/s step
had a worst one-second send-lag p99 of 0.296 ms with the null sink and 84.799 ms with Kafka. The results
help locate where to investigate and do not establish the cause of the stalls. Container capacity remains
unconfirmed. Repeat constant-rate confirmations with the final resource limits on the measurement machine.
Choose experimental rates that pass generator and collector validity together under open-loop load.

## 5. Collector (`collector`)

### 5.1 Reading and completion

The collector waits up to 10 min for `run-plan.json`. Within the same two-vCPU container, one platform
thread reads `rated-events` and `dead-letter`, and another reads `usage-aggregates`. Each reader owns a
Kafka consumer, manually assigns all its partitions, seeks to their earliest offsets, and uses
`isolation.level=read_committed` and `max.poll.records=4000`. Neither reader uses a consumer group
or commits offsets.

For `DONE`, the collector must have seen as many distinct rated flush IDs as there are input partitions,
and all three output topics must have been quiet for 10 s. After that period, each reader finishes its
current batch, polls an empty batch, and checks its positions against the broker's last stable offsets.
Both readers wait between batches while the coordinator checks for two zero-lag confirmations taken
after the latest received record and less than one second old. An unknown offset cannot confirm drain.
Two minutes without output or a shared 2 h hard timeout ends an incomplete run, including during drain.
The collector then waits up to 60 s for `expected.json`
and checks for `valid-ids.bin`. It queries the earliest offsets of all four experiment topics to verify
that retention has preserved the full log. The wait periods are configurable with `COLLECTOR_*`
environment variables and the resolved configuration is logged at startup.

### 5.2 Latency and throughput

Immediately after each `poll()`, the collector takes one receive timestamp for the batch on the
generator's monotonic run clock (§4.4). End-to-end latency is that timestamp minus the event's
intended send timestamp, `scheduledSendTime`. It includes waiting in the generator, Kafka, the
pipeline and the collector. Only the first delivery of each rated traffic ID contributes latency.

HdrHistogram records microseconds with three significant digits. One-second histograms group events
by receive time and include warm-up. The summary histogram uses events whose intended send time is
at or after the warm-up boundary, including events received while the pipeline drains. Negative
latencies are counted and invalidate the run. Values above one hour are clipped and counted. The
summary reports count, mean, p50, p90, p99, p99.9, p99.99 and max. Throughput mean uses receive
intervals with start times between the end of warm-up and the planned end. The peak is the highest
count across all intervals.

### 5.3 Delivery and aggregation checks

`Roaring64Bitmap` tracks distinct rated IDs. Each additional delivery counts as a duplicate.
The exact set differences against `valid-ids.bin` give lost and unexpected IDs. The collector also
compares usage and cost totals across distinct rated events with the generator's totals. It compares
dead-letter counts by rejection reason and tracks repeated dead-letter IDs where the ID is known.
Malformed payloads without an ID contribute only to the per-reason counts.

The collector sums closed-window counts, usage and costs, and counts repeated subscriber/window
keys. The duplicate-window bitmap stores the window in the high bits so nearby subscribers share
Roaring containers. The collector compares the totals with `expected.json`. When the late-dropped
counter is available from the configured pipeline metrics URLs, the collector can subtract it from
the expected event count.
The usage and cost of late-dropped events are unknown. Aggregate checks report `MATCH`,
`MATCH_EXCEPT_LATE`, `DIFFERENCE` or `NOT_APPLICABLE` (baseline). Delivery and aggregate discrepancies
are reported as pipeline outcomes, separately from measurement validity. The smoke script also
requires zero lost and duplicated rated events.

### 5.4 Recovery

The default reference p99 is the median of the one-second p99 values in non-empty, full base-level
seconds after warm-up and before the first burst. `COLLECTOR_RECOVERY_BASELINE` can also select
`base-level` over the entire planned run or `fixed:<ms>`. For each completed burst in the plan
and each optional restart mark in `marks.json`, recovery is the time to the start of the first
stretch of 10 consecutive non-empty seconds with p99 strictly below 1.2 times the reference p99.
The search for a burst ends at the next burst or at the end of the recorded series. The factor and hold
time are configurable with `COLLECTOR_RECOVERY_FACTOR` and `COLLECTOR_RECOVERY_HOLD`.

### 5.5 Results and monitoring

The run directory contains `latency.hlog` (one HdrHistogram per receive second), `timeseries.csv`
(load level, output counts, latency percentiles and collector health per second), and `summary.json`.
The coordinator merges reader counts and lag by UTC second on the shared run clock as each second
closes. It publishes the combined gauges during the run, giving each reader up to the following
second to supply its sample. The CSV includes each reader's lag, sample timestamp, and status
(`KNOWN`, `UNKNOWN` for an unavailable Kafka lag, or `MISSING` for a missed sample). It also includes
the absolute timestamp difference when both samples exist. Prometheus exposes the difference as
`collector_lag_sample_skew_seconds`; the summary reports sample coverage and maximum skew.
The summary links to run inputs and records completion, validity, latency, throughput, delivery,
aggregation and recovery, along with scenario, commit, JVM flags, JDK and available environment
metadata. `scripts/write-environment.sh` records the host, VM resources, disk and resolved Compose
configuration for the summary. Smoke output lives under `results/smoke/`, with
`measurementRun: false`. Prometheus scrapes `collector:8080/metrics` for output counters, last-second
latency and collector health gauges, and JVM metrics. The collector runs with ZGC (§2.2).

### 5.6 Measurement validity

After warm-up, the collector samples its unread output records once a second using each consumer's
local lag to the last stable offset. It divides their sum by the received rate across all three output
topics over the latest five seconds. Unknown or missing lag leaves the combined sample unavailable.
An unavailable combined backlog check after warm-up invalidates the run. The limit is 50 ms of
traffic at rates of at least 100 records/s and 100 records below that rate. The post-poll
batch-processing p99.9 limit across both readers is 100 ms. These
thresholds are configurable with `COLLECTOR_MAX_BEHIND_TIME`, `COLLECTOR_MIN_RATE_FOR_TIME`,
`COLLECTOR_MAX_RECORDS_BEHIND_LOW_RATE`, `COLLECTOR_MAX_BATCH_TIME_PERCENTILE` and
`COLLECTOR_MAX_BATCH_TIME`. Wall-clock age since broker append is reported for diagnostics because it
includes time waiting for a transaction to commit.

An incomplete end, missing generator results, invalid generator timing or delivery, collector
backlog or batch-time violations, failed retention verification, negative end-to-end latencies or
undecodable output invalidates the run. Read `invalidReasons` alongside `valid` in the summary.

### 5.7 Collector capacity checks

`scripts/measure-collector.sh` measures drain rate after preloading `rated-events` (20 million records
by default) and can then run an open-loop confirmation through the baseline. In the saved
`results/measurements/functional-check-drain/` tooling check, the collector read all 2 million
prefilled records with zero losses or duplicates. The one full second of the drain contained
942,133 rated events. The collector flagged two seconds of backlog. This was a functional check
with a preloaded topic. The full drain test and a valid open-loop confirmation are still pending.

## 6. Pipelines

### 6.0 Baseline (`pipeline-baseline`)

One application platform thread polls `cdr-events`, applies the shared `EventProcessor` with
reference data from the same scenario, and sends to `rated-events` or `dead-letter` with the original
Kafka key and input timestamp. The broker assigns the output append timestamp (§2.1). For each
non-empty poll batch, the baseline flushes the producer and commits input offsets synchronously only
after all sends succeed. A send failure stops the pipeline with the batch uncommitted. A restart can
replay records already produced from that batch, so delivery is at least once.

The baseline uses the Kafka client producer defaults, including idempotence, `acks=all` and
`linger.ms=5`. It performs no window aggregation, and the smoke script sets
`COLLECTOR_EXPECT_AGGREGATES=false`. The baseline supplies a latency reference for the shared
broker, client and processing path without window state. The Compose profile `baseline` uses the
same resource limits and pipeline JVM flags planned for the compared variants. Use G1 as the
common pipeline GC, with a 1 GiB fixed heap and `AlwaysPreTouch` (§2.2). The 2 GiB container limit
leaves room for native allocations, including RocksDB in Kafka Streams. Generator and collector
use ZGC to limit pauses in the instruments.

#### Container smoke result

`scripts/run-smoke.sh short-bursts 0.1` rebuilt the experiment images, recreated the four Kafka
topics, recorded the environment, and ran the generator, baseline and collector in separate
containers. Seed 34, a 30 s warm-up and a 3 min duration give one complete burst after warm-up.
The offered rate was 1,000 events/s in the base state and 3,000 events/s in that burst.

Run `20261211-213613` (UTC ID) ended in `DONE` with `valid: true`, no invalid reasons and
`measurementRun: false`. In `results/smoke/short-bursts/baseline/20261211-213613/summary.json`,
all 245,494 expected rated IDs and all 12 flush IDs arrived. Lost, duplicated and unexpected rated
IDs were all zero. Dead-letter counts and rated usage and costs matched, and retention checks passed.
Post-warm-up latency p50 was 4.251 ms and p99 was 9.503 ms, with zero negatives. Generator send-lag
p99.9 was 3.417 ms, and the collector recorded zero unread records at its sampling points and a
batch-processing p99.9 of 2.191 ms. The recovery estimator reported 4.825 s for the 3× burst.
These results verify the container wiring and result files at smoke load.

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

One platform thread owns the consumer, including subscription, poll, synchronous commit and close.
One batch is active at a time. `PIPELINE_MAX_POLL_RECORDS` (positive integer, default 500) sets
[Kafka max.poll.records](https://kafka.apache.org/40/generated/consumer_config.html#consumerconfigs_max.poll.records)
across all input partitions of an instance. Kafka may cache more fetched records internally. The number
of outputs can exceed the batch size when a record closes many windows.

Each nonempty poll opens a JDK 25 `StructuredTaskScope` with `Joiner.awaitAllSuccessfulOrThrow()` and forks one
virtual thread per represented partition. Each task processes records in offset order. The shared
producer uses the baseline defaults. After joining all tasks the owner flushes the producer once and
checks callback failures across all three topics before committing the next offsets. A task or send
failure stops the instance without committing that batch. A commit error also stops processing.
Restart resumes at broker-committed offsets and can repeat outputs. Only this module enables preview,
including its Docker JVM. Kafka client logging uses WARN as in the baseline.

One in-memory window index and watermark per input partition follow §3 and §4.6. On revocation
or loss the instance discards that partition's state without emitting partial windows. A new owner
starts empty. Contributions to open windows from already committed input can be lost, even when
all rated events arrive. At-least-once delivery of individual events does not ensure durable windows.

**Separate decision for a future experiment.** Overlapping poll batches would require explicit
partition scheduling, commit tracking and rebalance handling. With a single batch a second limit
equal to the poll size would produce identical workloads in both modes.

#### Phase 4 prototype runs (2026-12-20)

Both runs of `scripts/run-smoke.sh --full-ramp` used the §9 settings verified in each
`run-plan.json`. Results are under `results/smoke/steady-ramp/vthreads/<run>/`.

| Run (UTC) | Kafka client logging | Generator send-lag p99.9 after warm-up | Seconds over collector backlog limit | Valid |
|---|---|---:|---:|---|
| 20261220-082426 | DEBUG (missing logging configuration) | 180.095 ms | 16 | false |
| 20261220-085003 | WARN (aligned with baseline) | 45.855 ms | 17 | false |

Both reached DONE with all 5,433,322 expected rated traffic IDs and 12 flush IDs, zero lost,
duplicate or unexpected traffic IDs, matching rejects and rating totals, zero late drops and MATCH
for aggregate totals. In the second run all 17 backlog violations coincided with bursts of aggregate
output during window closure or final flush. Peak sampled backlog was 167,629 records. The generator
exceeded the 10 ms threshold in both runs. These runs verify functional behavior only and
establish no sustainable rate.

On 2026-12-24 the short control on a quieter host passed generator validity but had one
collector backlog violation at final drain. A diagnostic collector with a separate
aggregate read loop then passed the same short profile with the original two vCPU limit.
It combines counts and lag from both readers by UTC-second bucket, using the existing
validity thresholds. The 20-minute run `20261224-172343` at scale 0.1 returned DONE and
`valid: true`. Generator send-lag p99.9 was 1.795 ms and collector batch p99.9 was 4.487 ms
with zero one-second backlog violations. All expected rated and flush IDs arrived and
aggregate totals matched. That run used the diagnostic Compose override in
`results/diagnostics/phase4-quiet/`. The full artifacts are under
`results/smoke/steady-ramp/vthreads/20261224-172343/`. The production port is described in §5.1.

The production run `20261227-113152` reached DONE, with MATCH for the aggregates and a valid
generator (3.541 ms send-lag p99.9). It failed the collector backlog check at two regular window
closures, on the 8,000 and 9,000 events/s steps. The samples contained 31,458 and 67,541 unread
aggregate records, with zero unread records on the other reader. Both returned to zero at the next
sample. The final flush passed the backlog check. See `results/diagnostics/phase4-collector-port/`.

### Functional equivalence

Each variant supplies a lifecycle adapter to the same Testcontainers Kafka fixture in `common`.
In a failure-free run, wait for the pipeline group's committed offsets to cover all input, then
snapshot the read-committed end offsets of every partition of all three output topics. Read up to
those offsets and compare rated events, dead letters and final aggregates including multiplicities
against fixed expectations. This detects duplicates and extra records after the last expected output.
The fixture uses two input partitions, two partitions for each of rated events and aggregates, and
one for dead letters. The first partition commits its initial records before the second receives
traffic with earlier timestamps. The expected output includes nine rated records (two flushes and
one late event among them), two dead letters and three final windows. Future variants can use
`testImplementation(testFixtures(project(":common")))` and supply a launcher that takes the broker,
group ID and scenario file and returns a handle for shutdown.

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

- **Same absolute load for all variants**: a scenario file defines absolute rates (events/s), and every variant
  gets exactly the same input. The rates in the files are placeholders until the capacities are measured.
  In Phase 7 the load levels are chosen relative to the measured capacities (e.g. bursts 2-10x of a
  reference capacity). The results report the **effective overload factor of each variant** (offered rate /
  that variant's own sustainable rate), because the same absolute burst is a different overload for each.
- `generator-capacity.yaml` is not an experiment scenario; it measures the generator itself (§4.10).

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
| 3 | `collector`, `pipeline-baseline`, container profiles and smoke script | build passes and the baseline container smoke run is valid with zero losses and duplicates |
| 4 | `pipeline-vthreads` + functional-equivalence test harness | valid full-duration scaled `steady-ramp` prototype run (below) |
| 5 | `pipeline-kafka-streams` | passes equivalence test |
| 6 | `pipeline-pekko` | passes equivalence test |
| 7 | `scripts/run-scenario.sh`, all 5 scenarios, restart scenario, Grafana dashboard | 1 run of every scenario x variant |
| 8 | Hardening: repeated runs, result aggregation (median, CI), README for reproducing | full benchmark campaign can be started with one command |

Run the Phase 4 prototype with `scripts/run-smoke.sh --full-ramp`. Check `run-plan.json` for
steady-ramp, seed 1001, 20 minutes including 2 minutes of warm-up and only `GEN_RATE_SCALE=0.1`
overridden (500–9,000 events/s). Require DONE, valid generator and collector, all 12 flush IDs,
exact rated delivery and totals, matching rejects and MATCH for aggregates. This development run
has `measurementRun: false`. Confirm individual rates separately when preparing the benchmark campaign.

Before the benchmark campaign, confirm the generator's valid container rate, measure the collector's
full drain rate, and confirm both instruments meet their validity limits under open-loop load.
For sustained trials on the fanless MacBook Air, interleave variants and allow cool-down between
runs. A Linux machine with active cooling is an option for the final campaign. Repeat capacity
checks under the selected machine's resource limits.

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
- 2026-12-10 (Phase 1): `padding` is an ASCII string, and the configured message size is the size of the
  whole serialized message (padding = target - size of the other fields). Reason: exact, reproducible sizes;
  `byte[]` padding would be Base64 in JSON (+33 % and extra encoding work).
- 2026-12-10 (Phase 1): late events are dropped from aggregation and counted, identically in all variants:
  one `allowedLateness` setting (= Kafka Streams grace), watermark per partition (= stream time), metric
  `pipeline.late.events.dropped` everywhere. Reason: this is what Kafka Streams does natively; sending late
  events to `dead-letter` cannot be done the same way in Kafka Streams.
- 2026-12-10 (Phase 1): peak hours are configurable in `ReferenceDataConfig` (default 08:00-20:00 UTC).
  The `Rater` uses only `eventTime`, never the system clock, and the generator uses the same `Rater` for
  expected totals. Reason: deterministic, reproducible costs that the collector can verify.
- 2026-12-10 (Phase 1): `EventProcessor` (decode -> validate -> enrich -> rate) lives in `common`, the input
  topic is read as `byte[]` by all variants, Kafka `Serializer`/`Deserializer` adapters live in `common`
  (`kafka-clients` compileOnly), money is a `long` in micro-units. Reason: one implementation of all
  business logic and serialization, so variants differ only in orchestration.
- 2026-12-10 (Phase 0): shared Gradle build logic lives in `buildSrc` convention plugins
  (`mvno.java-conventions`, `mvno.java-application`); `--enable-preview` is set only in
  `pipeline-vthreads/build.gradle.kts` (compile, test, run).
- 2026-12-11 (Phase 2): Zipf exponent **0.6** in all scenario files (configurable). Reason: with 1.0 and
  1M subscribers the top subscriber alone produces ~7 % of all events (with 0.6: ~0.16 %), which creates hot
  partitions; throughput would then be limited by one partition, not by the architecture. `expected.json`
  reports the share of events per partition and its max/mean ratio, so skew is visible for every run.
- 2026-12-11 (Phase 2): flush events = valid events of the reserved subscriber index 0, one per partition, with
  an event time beyond the last window end + allowed lateness; the collector ignores that msisdn. Reason:
  recognisable from the payload alone in every output topic. A Kafka header would have to be copied to
  `rated-events` by each pipeline, which is orchestration code that differs per variant.
- 2026-12-11 (Phase 2): event time is anchored to the wall clock (eventTime = intended send time - U(0, 1 s)),
  and the delay must be shorter than the allowed lateness, so normal scenarios have no late events. Reason:
  windows close in real time, as in production. A compressed event-time clock for `daily-profile` would close
  windows 60x faster and change the aggregation load. Side effect: peak-surcharge totals depend on the time of
  day of a run; `expected.json` is still exact.
- 2026-12-11 (Phase 2): arrivals are Poisson (MMPP, generated by thinning) in every scenario, including
  `steady-ramp`. Reason: one arrival model everywhere.
- 2026-12-11 (Phase 2): **same absolute load for all variants**. In Phase 7 the load levels are chosen
  relative to the measured capacities, and the results report each variant's effective overload factor.
- 2026-12-11 (Phase 2): run validity = send-lag p99.9 after warm-up <= 10 ms, no producer errors, every event
  acknowledged. Reason: the generator must never be the bottleneck (§2). The warm-up is excluded because it
  also contains the generator's own JIT warm-up.
- 2026-12-11 (Phase 2): idempotent producer with `acks=all` in the generator. Reason: retries cannot create
  duplicates, so every duplicate the collector counts comes from the pipeline under test.
- 2026-12-11 (Phase 2): Prometheus mounts `infra/prometheus/` as a directory instead of the single file.
  Reason: on Docker Desktop, a single-file bind mount loses the file when it is edited, and the reload
  fails.
- 2026-12-11 (Phase 2): producer `linger.ms=5` (not 1). Measured (§4.10): with 1 ms, the target rate is reached
  but the send lag exceeds 10 ms from 50k/s on (many small batches overload the co-located broker); with 5 ms,
  the generator keeps its schedule up to 100k/s. Effect on results: up to 5 ms of producer batching delay is
  inside every measured latency (latency starts at the intended send time). This raises the latency floor
  equally for all variants and must be stated with the latency results.
- 2026-12-11 (Phase 2): the generator JVM runs with ZGC (`-XX:+UseZGC -Xms2g -Xmx2g -XX:+AlwaysPreTouch`). Reason:
  with G1, young-GC pauses of 10-100 ms stopped the sender thread and made runs invalid at every rate. The flag
  applies to the generator only; the pipelines' JVM flags are a separate, identical setting for all variants.
- 2026-12-11 (Phase 2): measured host generator capacity = 100k events/s valid against the Docker broker
  (§4.10). The container load limit is determined separately (§4.11).
- 2026-12-11: topics are recreated before every run with fixed partitions (12 / 12 / 12 / 1) and a 1-h / 2-GiB-per-partition
  retention cap, configurable in `infra/.env`. Reason: recreating bounds the disk use to one run; a really short retention would
  delete unconsumed input during overload and fake losses.
- 2026-12-11 (Phase 3): generator and collector derive latency timestamps from a shared monotonic run clock
  to avoid wall-clock corrections inside the Docker VM (§4.4).
- 2026-12-11 (Phase 3): validate the collector using sampled lag to the last stable offset and the
  time to process poll batches. Broker append age includes transaction visibility delay (§5.6).
- 2026-12-11 (Phase 3): baseline uses shared event processing and commits after successful sends.
  Its output provides a reference for the cost of the path without window aggregation (§6.0).
- 2026-12-20 (Phase 4): use one poll batch and one size limit (§6.3) to keep partition order and a
  single commit barrier. Discard revoked in-memory state so the effect of state durability is visible.
  Scale the prototype ramp to 0.1 because the full input estimate exceeds retention and container
  capacity still needs confirmation.
