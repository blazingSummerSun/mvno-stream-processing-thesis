# CLAUDE.md

This repository is the experimental code of a bachelor thesis:
**"Comparative Analysis of Stream Processing Architectures for Telecom Traffic on the JVM Under Bursty Load"**.

It compares three functionally equivalent implementations of one telecom event pipeline
(parse/validate -> enrich -> rate -> windowed aggregation -> output) under bursty load:

1. `pipeline-kafka-streams` - Kafka Streams (exactly-once v2).
2. `pipeline-pekko` - Apache Pekko Streams + Pekko Connectors Kafka (at-least-once, backpressure).
3. `pipeline-vthreads` - plain Kafka clients + Java virtual threads + structured concurrency (at-least-once).

The full specification is in `docs/DESIGN.md`. Read it before any non-trivial change and
keep it up to date when a design decision changes. The roadmap (phases) is at its end.

## Tech stack (fixed)

- Java 25 (Gradle toolchain), **Java only - no Kotlin, no Spring**.
- Gradle Kotlin DSL, multi-module, versions in `gradle/libs.versions.toml`.
- Apache Kafka clients / Kafka Streams, Apache Pekko Streams + Pekko Connectors Kafka (Java DSL),
  HdrHistogram, Micrometer + Prometheus registry, Jackson, JUnit 5, Testcontainers, JMH.
- Docker Compose for Kafka (KRaft, single broker), Prometheus, Grafana.
- Use the latest stable versions; check them instead of guessing.

## Modules

`common`, `generator`, `collector`, `pipeline-kafka-streams`, `pipeline-pekko`,
`pipeline-vthreads`, `benchmarks-jmh`, plus `infra/` (docker compose, Prometheus, Grafana),
`scenarios/` (YAML scenario files), `scripts/` (run scenarios, collect results), `results/` (git-ignored).

## Rules that protect the validity of the experiment

- **All business logic lives in `common`** (event model, codec, validation, enrichment, rating,
  window aggregation function). Pipeline modules contain only orchestration code for their
  framework. Never duplicate or "optimise" business logic inside one pipeline only.
- **Fairness**: identical topics, partitions, serialisation, reference data, resource limits and
  comparable tuning for all variants. Any framework-specific tuning must be a named config option,
  documented in `docs/DESIGN.md`, and logged at startup.
- **Open-loop load**: the generator sends on a fixed schedule and stamps each event with its
  *intended* send time; latency is always measured from that time (coordinated omission).
- Every event has a unique `eventId`; the collector must be able to detect lost and duplicated events.
- No hidden state: no static mutable singletons, all configuration via env vars / config file,
  printed at startup.
- Structured concurrency is a **preview API in JDK 25** (JEP 505: `StructuredTaskScope.open(...)`
  with `Joiner`). Use the JDK 25 API, not the Java 21 `ShutdownOnFailure` API.
  `--enable-preview` is enabled only in `pipeline-vthreads` (compile, test, run).

## Commands

- Build and test: `./gradlew build`
- One module: `./gradlew :pipeline-vthreads:test`
- Infrastructure: `docker compose -f infra/docker-compose.yml up -d`
- Run a scenario: `scripts/run-scenario.sh <variant> <scenario> <repetitions>` (once it exists)

## Way of working

- Work phase by phase as listed in `docs/DESIGN.md` -> "Roadmap". Do not start the next phase
  unless asked.
- Before writing code for a phase, present a short plan (files, classes, tests) and wait for approval.
- Every phase ends with `./gradlew build` passing and tests for the new code.
  Kafka-dependent code gets integration tests with Testcontainers; Kafka Streams topology also
  with `TopologyTestDriver`.
- Keep commits small, one logical step each, with clear messages.
- Write code comments and docs in English. Prefer simple, readable code over clever code:
  the code size of each pipeline is itself a measured result.
- If something in the design looks wrong or unclear, say so and propose an alternative instead of
  silently deviating from it.
