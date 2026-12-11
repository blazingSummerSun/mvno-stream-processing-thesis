package com.example.mvno.collector;

import org.HdrHistogram.Histogram;

/**
 * Durations in microseconds, recorded twice: into a histogram of the whole run after warm-up and into the histogram of
 * the current 1-s interval. Values above one hour are clipped to one hour (and counted); negative values are not
 * recorded but counted (for latency they would mean that the clocks of generator and collector differ).
 * Single-threaded (the collector's poll loop).
 */
final class DurationRecorder {

    static final long MAX_MICROS = 3_600_000_000L;
    private static final int DIGITS = 3;

    private final Histogram total = new Histogram(MAX_MICROS, DIGITS);
    private Histogram interval = new Histogram(MAX_MICROS, DIGITS);
    private long negative;
    private long clipped;

    void record(long micros, boolean afterWarmUp) {
        if (micros < 0) {
            negative++;
            return;
        }
        long value = micros;
        if (value > MAX_MICROS) {
            clipped++;
            value = MAX_MICROS;
        }
        interval.recordValue(value);
        if (afterWarmUp) {
            total.recordValue(value);
        }
    }

    /** Ends the current interval: returns its histogram and starts a new one. */
    Histogram closeInterval() {
        Histogram closed = interval;
        interval = new Histogram(MAX_MICROS, DIGITS);
        return closed;
    }

    /** All values after warm-up. */
    Histogram total() {
        return total;
    }

    long negative() {
        return negative;
    }

    long clipped() {
        return clipped;
    }
}
