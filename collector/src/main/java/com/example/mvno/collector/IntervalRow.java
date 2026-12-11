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
        long recordsBehind,
        Double behindMillis,
        long batchMaxMicros,
        long appendAgeP99Micros,
        long appendAgeMaxMicros,
        boolean collectorViolation) {

    static final String CSV_HEADER = "epochSecond,tSecond,level,warmUp,rated,duplicates,deadLetters,aggregates,"
            + "p50Ms,p90Ms,p99Ms,p999Ms,maxMs,recordsBehind,behindMs,batchMaxMs,appendAgeP99Ms,appendAgeMaxMs,"
            + "collectorViolation";

    static long percentile(Histogram h, double p) {
        return h.getTotalCount() == 0 ? 0 : h.getValueAtPercentile(p);
    }

    String toCsv() {
        return String.join(",",
                Long.toString(epochSecond), Long.toString(tSecond), level, warmUp ? "1" : "0",
                Long.toString(rated), Long.toString(duplicates), Long.toString(deadLetters), Long.toString(aggregates),
                ms(p50Micros), ms(p90Micros), ms(p99Micros), ms(p999Micros), ms(maxMicros),
                Long.toString(recordsBehind), behindMillis == null ? "" : String.format("%.3f", behindMillis),
                ms(batchMaxMicros), ms(appendAgeP99Micros), ms(appendAgeMaxMicros), collectorViolation ? "1" : "0");
    }

    private static String ms(long micros) {
        return String.format("%.3f", micros / 1_000.0);
    }
}
