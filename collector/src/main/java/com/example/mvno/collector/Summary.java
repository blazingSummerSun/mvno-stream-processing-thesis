package com.example.mvno.collector;

import com.example.mvno.common.run.LagSummary;
import java.util.List;
import java.util.Map;
import tools.jackson.databind.JsonNode;

/**
 * Content of {@code summary.json}: one run of one variant in one scenario. Times are epoch microseconds, durations
 * microseconds unless the name says otherwise. Sections that need the generator's report are null if it is missing.
 *
 * @param measurementRun false if the generator ran with overrides (smoke or development run); such a run must never
 *                       be used as a measurement
 * @param valid          the run can be used: generator valid, collector complete and not behind, no data deleted by
 *                       retention, all run files present, all output records decodable
 * @param environment    content of {@code environment.json} written by the run script (machine, Docker resources,
 *                       container limits, JVM flags and JDK of every image), or null
 */
record Summary(
        String scenario,
        String variant,
        String runId,
        String gitCommit,
        String writtenAt,
        boolean measurementRun,
        Map<String, String> overrides,
        boolean valid,
        List<String> invalidReasons,
        String endState,
        Map<String, String> files,
        Times times,
        Latency latency,
        Throughput throughput,
        EventLedger.Result events,
        AggregateCheck.Result aggregates,
        RecoveryAnalyzer.Result recovery,
        CollectorValidity.Result collector,
        LagSampling lagSampling,
        LagSummary appendAgeInformational,
        Retention retention,
        Map<String, Long> undecodableRecords,
        Generator generator,
        Map<String, Object> collectorRuntime,
        JsonNode environment) {

    record Times(long startEpochMicros, long warmUpEndMicros, long plannedEndMicros, Long firstReceiveMicros,
                 Long lastReceiveMicros) {
    }

    /** Latency after warm-up (events intended at or after the warm-up end), first deliveries only. */
    record Latency(long count, long p50Micros, long p90Micros, long p99Micros, long p999Micros, long p9999Micros,
                   long maxMicros, double meanMicros, long negativeCount, long clippedCount) {
    }

    /** Rated events (first deliveries) per second, by receive time, after warm-up. */
    record Throughput(double meanPerSecond, long peakPerSecond, long seconds) {
    }

    /** Counts of wall-second buckets, including warm-up and drain. */
    record LagSampling(long pairedSeconds, long missingSeconds, long unknownSeconds, Long maxSampleSkewMicros) {
    }

    /** Partitions whose log start offset was above 0 at the end (retention deleted data during the run). */
    record Retention(boolean ok, Map<String, Long> nonZeroLogStartOffsets) {
    }

    record Generator(boolean valid, List<String> invalidReasons, LagSummary sendLagAfterWarmUp, long eventsSent,
                     long eventsAcked) {
    }
}
