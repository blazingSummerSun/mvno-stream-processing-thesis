package com.example.mvno.collector;

import com.example.mvno.common.model.ControlEvents;
import com.example.mvno.common.model.UsageAggregate;
import com.example.mvno.common.run.TypeTotals;
import org.roaringbitmap.longlong.Roaring64Bitmap;

/**
 * Sums of {@code usage-aggregates} compared with the expected totals of all valid events. After the flush every window
 * is closed, so the sums must equal the expected totals minus the events that the pipeline dropped as late (its
 * {@code pipeline_late_events_dropped_total}). Differences are reported, never treated as an error: duplicates of the
 * at-least-once variants (a window emitted twice) show up here on purpose. Late-dropped events are known only as a
 * count, so only the event count can be corrected for them.
 */
final class AggregateCheck {

    /**
     * {@code MATCH}: sums equal the expected totals, no window twice. {@code MATCH_EXCEPT_LATE}: the event count matches
     * after subtracting the late-dropped events, but the usage sums cannot be checked (the dropped events' usage is
     * unknown). {@code DIFFERENCE}: anything else. {@code NOT_APPLICABLE}: pipeline without windows (baseline).
     */
    enum Status { MATCH, MATCH_EXCEPT_LATE, DIFFERENCE, NOT_APPLICABLE }

    // The window occupies 34 bits and the subscriber index occupies 30 bits.
    private static final int WINDOW_BITS = 34;
    private static final long WINDOW_BASE_SHIFT_MS = 86_400_000L;

    private final long windowBaseMs;
    private final Roaring64Bitmap windowKeys = new Roaring64Bitmap();
    private TypeTotals aggregated = TypeTotals.ZERO;
    private long records;
    private long duplicateWindows;

    /** @param runStartMicros t0 of the run; window keys are relative to one day before it */
    AggregateCheck(long runStartMicros) {
        this.windowBaseMs = runStartMicros / 1_000 - WINDOW_BASE_SHIFT_MS;
    }

    /** Returns true if this (subscriber, window) was already received. Flush aggregates are ignored. */
    boolean onAggregate(UsageAggregate a) {
        if (a.msisdn() == null || ControlEvents.isFlush(a.msisdn())) {
            return false;
        }
        records++;
        aggregated = aggregated.plus(new TypeTotals(a.eventCount(), a.totalDurationSec(), a.totalBytes(),
                a.totalSmsCount(), a.totalCostMicros()));
        long packed = (Long.parseLong(a.msisdn().substring(3)) << WINDOW_BITS)
                | (a.windowStart() / 1_000 - windowBaseMs);
        // Put the window first so nearby subscriber indices share Roaring containers.
        long key = Long.rotateRight(packed, WINDOW_BITS);
        if (windowKeys.contains(key)) {
            duplicateWindows++;
            return true;
        }
        windowKeys.addLong(key);
        return false;
    }

    long records() {
        return records;
    }

    /**
     * @param lateDropped late events dropped by the pipeline, or null if unknown
     * @param unexplainedEvents aggregated events - (expected events - late dropped); null if late-dropped is unknown
     */
    record Result(Status status, long records, long duplicateWindows, TypeTotals expected, TypeTotals aggregated,
                  TypeTotals difference, Long lateDropped, Long unexplainedEvents) {
    }

    Result result(TypeTotals expected, Long lateDropped, boolean expectAggregates) {
        TypeTotals difference = aggregated.minus(expected);
        if (!expectAggregates) {
            return new Result(Status.NOT_APPLICABLE, records, duplicateWindows, expected, aggregated, difference,
                    lateDropped, null);
        }
        long late = lateDropped == null ? 0 : lateDropped;
        Long unexplained = lateDropped == null ? null : difference.events() + late;
        Status status;
        if (duplicateWindows == 0 && late == 0 && difference.equals(TypeTotals.ZERO)) {
            status = Status.MATCH;
        } else if (duplicateWindows == 0 && late > 0 && difference.events() + late == 0) {
            status = Status.MATCH_EXCEPT_LATE;
        } else {
            status = Status.DIFFERENCE;
        }
        return new Result(status, records, duplicateWindows, expected, aggregated, difference, lateDropped,
                unexplained);
    }
}
