package com.example.mvno.common.window;

import com.example.mvno.common.model.RatedEvent;
import com.example.mvno.common.model.UsageAggregate;

/**
 * Pure window aggregation function. Fits the Kafka Streams {@code Initializer}/{@code Aggregator} shape
 * ({@link #initial()}, {@link #add}) and is used the same way by the in-memory variants.
 * The window of the aggregate is taken from the first event added.
 */
public final class UsageAggregator {

    private final TumblingWindows windows;

    public UsageAggregator(TumblingWindows windows) {
        this.windows = windows;
    }

    /** The empty aggregate (no msisdn, no window yet). */
    public UsageAggregate initial() {
        return new UsageAggregate(null, 0, 0, 0, 0, 0, 0, 0);
    }

    /** Returns a new aggregate with {@code event} added; {@code accumulator} is not modified. */
    public UsageAggregate add(UsageAggregate accumulator, RatedEvent event) {
        long windowStart = windows.windowStart(event.eventTime());
        if (accumulator.eventCount() > 0
                && (!accumulator.msisdn().equals(event.msisdn()) || accumulator.windowStart() != windowStart)) {
            throw new IllegalArgumentException("event " + event.eventId() + " does not belong to aggregate of "
                    + accumulator.msisdn() + " @ " + accumulator.windowStart());
        }
        return new UsageAggregate(
                event.msisdn(),
                windowStart,
                windows.windowEnd(windowStart),
                accumulator.eventCount() + 1,
                accumulator.totalDurationSec() + event.durationSec(),
                accumulator.totalBytes() + event.bytes(),
                accumulator.totalSmsCount() + event.smsCount(),
                accumulator.totalCostMicros() + event.costMicros());
    }
}
