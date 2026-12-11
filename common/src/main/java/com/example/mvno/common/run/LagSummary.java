package com.example.mvno.common.run;

import org.HdrHistogram.AbstractHistogram;

/** Percentiles of a duration distribution (send lag, latency) in microseconds. */
public record LagSummary(long count, long p50Micros, long p99Micros, long p999Micros, long maxMicros) {

    public static final LagSummary EMPTY = new LagSummary(0, 0, 0, 0, 0);

    /** Summary of a histogram recorded in microseconds. */
    public static LagSummary of(AbstractHistogram h) {
        if (h.getTotalCount() == 0) {
            return EMPTY;
        }
        return new LagSummary(h.getTotalCount(), h.getValueAtPercentile(50), h.getValueAtPercentile(99),
                h.getValueAtPercentile(99.9), h.getMaxValue());
    }
}
