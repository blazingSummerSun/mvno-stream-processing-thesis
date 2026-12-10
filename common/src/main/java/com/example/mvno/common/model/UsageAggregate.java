package com.example.mvno.common.model;

/**
 * Usage totals of one subscriber in one tumbling event-time window [windowStart, windowEnd)
 * (output topic {@code usage-aggregates}). Times in epoch microseconds.
 *
 * <p>The initial (empty) aggregate has {@code msisdn == null} and {@code eventCount == 0}; see
 * {@link com.example.mvno.common.window.UsageAggregator}.
 */
public record UsageAggregate(
        String msisdn,
        long windowStart,
        long windowEnd,
        long eventCount,
        long totalDurationSec,
        long totalBytes,
        long totalSmsCount,
        long totalCostMicros) {
}
