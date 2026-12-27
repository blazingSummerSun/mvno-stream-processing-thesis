package com.example.mvno.collector;

import org.HdrHistogram.Histogram;

/**
 * One second of the time series (by the collector's receive time), one line of {@code timeseries.csv}.
 * Latency and append age in microseconds; {@code behindMillis} is null when the input rate was too low to divide by.
 */
record IntervalRow(
        long epochSecond,
        long tSecond,
        String level,
        boolean warmUp,
        long rated,
        long duplicates,
        long deadLetters,
        long aggregates,
        long p50Micros,
        long p90Micros,
        long p99Micros,
        long p999Micros,
        long maxMicros,
        Long recordsBehind,
        Double behindMillis,
        long batchMaxMicros,
        long appendAgeP99Micros,
        long appendAgeMaxMicros,
        boolean collectorViolation,
        LagSample ratedLag,
        LagSample aggregateLag) {

    /** No timestamp means the reader missed the interval. A timestamp with no lag means Kafka lag was unknown. */
    record LagSample(Long sampledAtMicros, Long recordsBehind) {
        static final LagSample MISSING = new LagSample(null, null);

        String status() {
            return sampledAtMicros == null ? "MISSING" : recordsBehind == null ? "UNKNOWN" : "KNOWN";
        }
    }

    static final String CSV_HEADER = "epochSecond,tSecond,level,warmUp,rated,duplicates,deadLetters,aggregates,"
            + "p50Ms,p90Ms,p99Ms,p999Ms,maxMs,recordsBehind,behindMs,batchMaxMs,appendAgeP99Ms,appendAgeMaxMs,"
            + "collectorViolation,ratedLagStatus,aggregateLagStatus,ratedLagSampleMicros,aggregateLagSampleMicros,"
            + "lagSampleSkewMicros,ratedAndDeadLetterRecordsBehind,aggregateRecordsBehind";

    static long percentile(Histogram h, double p) {
        return h.getTotalCount() == 0 ? 0 : h.getValueAtPercentile(p);
    }

    String toCsv() {
        return String.join(",",
                Long.toString(epochSecond), Long.toString(tSecond), level, warmUp ? "1" : "0",
                Long.toString(rated), Long.toString(duplicates), Long.toString(deadLetters), Long.toString(aggregates),
                ms(p50Micros), ms(p90Micros), ms(p99Micros), ms(p999Micros), ms(maxMicros),
                number(recordsBehind), behindMillis == null ? "" : String.format(java.util.Locale.ROOT, "%.3f", behindMillis),
                ms(batchMaxMicros), ms(appendAgeP99Micros), ms(appendAgeMaxMicros), collectorViolation ? "1" : "0",
                ratedLag.status(), aggregateLag.status(), number(ratedLag.sampledAtMicros()),
                number(aggregateLag.sampledAtMicros()), number(lagSampleSkewMicros()),
                number(ratedLag.recordsBehind()), number(aggregateLag.recordsBehind()));
    }

    Long lagSampleSkewMicros() {
        return ratedLag.sampledAtMicros() == null || aggregateLag.sampledAtMicros() == null ? null
                : Math.abs(ratedLag.sampledAtMicros() - aggregateLag.sampledAtMicros());
    }

    private static String number(Long value) {
        return value == null ? "" : value.toString();
    }

    private static String ms(long micros) {
        return String.format(java.util.Locale.ROOT, "%.3f", micros / 1_000.0);
    }
}
