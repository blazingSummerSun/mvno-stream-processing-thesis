package com.example.mvno.common.window;

import java.time.Duration;

/**
 * Window settings shared by all variants. {@code allowedLateness} is the Kafka Streams grace period.
 * Both values must be whole milliseconds: Kafka Streams works with millisecond timestamps, and with
 * millisecond-aligned windows its decisions equal the microsecond decisions of {@link Watermarks}.
 */
public record WindowConfig(Duration size, Duration allowedLateness) {

    public static final WindowConfig DEFAULT = new WindowConfig(Duration.ofSeconds(60), Duration.ofSeconds(5));

    public WindowConfig {
        if (size == null || size.isNegative() || size.isZero()) {
            throw new IllegalArgumentException("size must be > 0");
        }
        if (allowedLateness == null || allowedLateness.isNegative()) {
            throw new IllegalArgumentException("allowedLateness must be >= 0");
        }
        if (size.toNanos() % 1_000_000 != 0 || allowedLateness.toNanos() % 1_000_000 != 0) {
            throw new IllegalArgumentException("size and allowedLateness must be whole milliseconds");
        }
    }

    public long sizeMicros() {
        return size.toNanos() / 1_000;
    }

    public long allowedLatenessMicros() {
        return allowedLateness.toNanos() / 1_000;
    }

    public TumblingWindows windows() {
        return new TumblingWindows(sizeMicros());
    }
}
