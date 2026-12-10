package com.example.mvno.common.window;

/**
 * Watermark of one partition (the equivalent of Kafka Streams stream time minus grace). Used by the Pekko and
 * virtual-threads variants; one instance per partition, not thread-safe.
 *
 * <p>Order per event, as in Kafka Streams: first {@link #observe(long)}, then {@link #isLate(long)}.
 */
public final class WatermarkTracker {

    private final TumblingWindows windows;
    private final long allowedLatenessMicros;
    private long maxEventTime = Watermarks.NO_WATERMARK;

    public WatermarkTracker(WindowConfig config) {
        this.windows = config.windows();
        this.allowedLatenessMicros = config.allowedLatenessMicros();
    }

    /** Advances the watermark with the event time of a rated event; returns the new watermark. */
    public long observe(long eventTime) {
        maxEventTime = Math.max(maxEventTime, eventTime);
        return watermark();
    }

    public long watermark() {
        return Watermarks.watermark(maxEventTime, allowedLatenessMicros);
    }

    public boolean isLate(long eventTime) {
        return Watermarks.isLate(eventTime, windows, watermark());
    }

    public boolean isWindowClosed(long windowEnd) {
        return Watermarks.isWindowClosed(windowEnd, watermark());
    }
}
