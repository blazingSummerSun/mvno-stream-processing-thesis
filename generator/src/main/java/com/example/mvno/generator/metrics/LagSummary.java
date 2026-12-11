package com.example.mvno.generator.metrics;

import org.HdrHistogram.Histogram;

/** Send-lag percentiles in microseconds. */
public record LagSummary(long count, long p50Micros, long p99Micros, long p999Micros, long maxMicros) {

    static LagSummary of(Histogram h) {
        if (h.getTotalCount() == 0) {
            return new LagSummary(0, 0, 0, 0, 0);
        }
        return new LagSummary(h.getTotalCount(), h.getValueAtPercentile(50), h.getValueAtPercentile(99),
                h.getValueAtPercentile(99.9), h.getMaxValue());
    }
}
