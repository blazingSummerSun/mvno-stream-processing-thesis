package com.example.mvno.common.window;

/**
 * Watermark rules, identical to Kafka Streams windowed aggregation with a grace period:
 * watermark = max event time seen (per partition) - allowed lateness; a window is closed when
 * {@code windowEnd <= watermark}; an event whose window is closed is late and is dropped from aggregation
 * (it is still rated and written to {@code rated-events}).
 */
public final class Watermarks {

    /** Watermark before any event was seen. */
    public static final long NO_WATERMARK = Long.MIN_VALUE;

    private Watermarks() {
    }

    public static long watermark(long maxEventTime, long allowedLatenessMicros) {
        if (maxEventTime == NO_WATERMARK) {
            return NO_WATERMARK;
        }
        return maxEventTime - allowedLatenessMicros;
    }

    public static boolean isWindowClosed(long windowEnd, long watermark) {
        return windowEnd <= watermark;
    }

    public static boolean isLate(long eventTime, TumblingWindows windows, long watermark) {
        return isWindowClosed(windows.windowEnd(windows.windowStart(eventTime)), watermark);
    }
}
