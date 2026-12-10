package com.example.mvno.common.window;

/** Tumbling event-time windows [start, start + size), aligned to the epoch. Times in epoch microseconds. */
public record TumblingWindows(long sizeMicros) {

    public TumblingWindows {
        if (sizeMicros <= 0) {
            throw new IllegalArgumentException("sizeMicros must be > 0");
        }
    }

    public long windowStart(long eventTime) {
        return Math.floorDiv(eventTime, sizeMicros) * sizeMicros;
    }

    /** Exclusive end of the window that starts at {@code windowStart}. */
    public long windowEnd(long windowStart) {
        return windowStart + sizeMicros;
    }
}
