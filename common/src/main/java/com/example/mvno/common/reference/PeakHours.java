package com.example.mvno.common.reference;

import java.time.LocalTime;

/**
 * Daily peak period in UTC, [start, end). If {@code start} is after {@code end}, the period wraps midnight
 * (e.g. 22:00-06:00). {@code start == end} means no peak period.
 */
public record PeakHours(LocalTime start, LocalTime end) {

    public static final PeakHours DEFAULT = new PeakHours(LocalTime.of(8, 0), LocalTime.of(20, 0));

    private static final long MICROS_PER_DAY = 86_400_000_000L;

    public PeakHours {
        if (start == null || end == null) {
            throw new IllegalArgumentException("start and end are required");
        }
    }

    /** Whether an event at {@code eventTimeMicros} (epoch microseconds, UTC) falls into the peak period. */
    public boolean isPeak(long eventTimeMicros) {
        long timeOfDay = Math.floorMod(eventTimeMicros, MICROS_PER_DAY);
        long from = start.toNanoOfDay() / 1_000;
        long to = end.toNanoOfDay() / 1_000;
        if (from <= to) {
            return timeOfDay >= from && timeOfDay < to;
        }
        return timeOfDay >= from || timeOfDay < to;
    }
}
