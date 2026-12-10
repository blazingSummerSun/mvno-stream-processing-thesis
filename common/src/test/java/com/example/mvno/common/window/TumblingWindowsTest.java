package com.example.mvno.common.window;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import org.junit.jupiter.api.Test;

class TumblingWindowsTest {

    private static final long MINUTE = 60_000_000L;
    private final TumblingWindows windows = new TumblingWindows(MINUTE);

    @Test
    void eventExactlyOnBoundaryStartsNewWindow() {
        assertThat(windows.windowStart(MINUTE)).isEqualTo(MINUTE);
        assertThat(windows.windowStart(MINUTE - 1)).isEqualTo(0);
        assertThat(windows.windowEnd(0)).isEqualTo(MINUTE);
    }

    @Test
    void lastMicrosecondBelongsToWindow() {
        long start = 5 * MINUTE;
        assertThat(windows.windowStart(start + MINUTE - 1)).isEqualTo(start);
    }

    @Test
    void negativeTimesUseFloor() {
        assertThat(windows.windowStart(-1)).isEqualTo(-MINUTE);
    }

    @Test
    void sizeNotAMultipleOfAMinute() {
        TumblingWindows sevenSeconds = new TumblingWindows(7_000_000);
        assertThat(sevenSeconds.windowStart(20_000_000)).isEqualTo(14_000_000);
        assertThat(sevenSeconds.windowEnd(14_000_000)).isEqualTo(21_000_000);
    }

    @Test
    void windowConfigConvertsToMicros() {
        WindowConfig config = WindowConfig.DEFAULT;
        assertThat(config.sizeMicros()).isEqualTo(MINUTE);
        assertThat(config.allowedLatenessMicros()).isEqualTo(5_000_000);
        assertThat(config.windows()).isEqualTo(windows);
    }

    @Test
    void invalidSizesAreRejected() {
        assertThatThrownBy(() -> new TumblingWindows(0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new WindowConfig(Duration.ZERO, Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new WindowConfig(Duration.ofSeconds(1), Duration.ofSeconds(-1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new WindowConfig(Duration.ofNanos(1_500_000), Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
