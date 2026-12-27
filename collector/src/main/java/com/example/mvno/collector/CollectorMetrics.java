package com.example.mvno.collector;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.function.DoubleSupplier;

/** Prometheus metrics of the collector ({@code collector_*}); the gauges show the last closed second. */
final class CollectorMetrics {

    final Counter rated;
    final Counter duplicates;
    final Counter deadLetters;
    final Counter aggregates;
    private volatile double latencyP50;
    private volatile double latencyP99;
    private volatile double latencyMax;
    private volatile double recordsBehind = Double.NaN;
    private volatile double lagSampleSkewSeconds = Double.NaN;
    private volatile double behindSeconds = Double.NaN;
    private volatile double batchMax;
    private volatile double appendAgeP99;
    private volatile double appendAgeMax;
    private volatile double flushSeen;

    CollectorMetrics(MeterRegistry registry) {
        rated = Counter.builder("collector.rated.events").description("rated events, first deliveries")
                .register(registry);
        duplicates = Counter.builder("collector.duplicates").description("rated events received more than once")
                .register(registry);
        deadLetters = Counter.builder("collector.dead.letters").register(registry);
        aggregates = Counter.builder("collector.aggregates").register(registry);
        gauge(registry, "collector.latency.p50.seconds", () -> latencyP50);
        gauge(registry, "collector.latency.p99.seconds", () -> latencyP99);
        gauge(registry, "collector.latency.max.seconds", () -> latencyMax);
        gauge(registry, "collector.records.behind", () -> recordsBehind);
        gauge(registry, "collector.lag.sample.skew.seconds", () -> lagSampleSkewSeconds);
        gauge(registry, "collector.behind.seconds", () -> behindSeconds);
        gauge(registry, "collector.batch.time.max.seconds", () -> batchMax);
        gauge(registry, "collector.append.age.p99.seconds", () -> appendAgeP99);
        gauge(registry, "collector.append.age.max.seconds", () -> appendAgeMax);
        gauge(registry, "collector.flush.events.seen", () -> flushSeen);
    }

    private static void gauge(MeterRegistry registry, String name, DoubleSupplier value) {
        Gauge.builder(name, value, DoubleSupplier::getAsDouble).strongReference(true).register(registry);
    }

    void update(IntervalRow row, long flushEventsSeen) {
        latencyP50 = row.p50Micros() / 1e6;
        latencyP99 = row.p99Micros() / 1e6;
        latencyMax = row.maxMicros() / 1e6;
        recordsBehind = row.recordsBehind() == null ? Double.NaN : row.recordsBehind();
        Long skewMicros = row.lagSampleSkewMicros();
        lagSampleSkewSeconds = skewMicros == null ? Double.NaN : skewMicros / 1e6;
        behindSeconds = row.behindMillis() == null ? Double.NaN : row.behindMillis() / 1e3;
        batchMax = row.batchMaxMicros() / 1e6;
        appendAgeP99 = row.appendAgeP99Micros() / 1e6;
        appendAgeMax = row.appendAgeMaxMicros() / 1e6;
        flushSeen = flushEventsSeen;
    }
}
