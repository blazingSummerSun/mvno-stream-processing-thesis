package com.example.mvno.common.window;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import org.junit.jupiter.api.Test;

class WatermarksTest {

    private static final long SEC = 1_000_000L;
    private final TumblingWindows windows = new TumblingWindows(60 * SEC);

    @Test
    void windowClosesExactlyWhenEndReachesWatermark() {
        long end = 60 * SEC;
        assertThat(Watermarks.isWindowClosed(end, end - 1)).isFalse();
        assertThat(Watermarks.isWindowClosed(end, end)).isTrue();
    }

    @Test
    void watermarkSubtractsAllowedLateness() {
        assertThat(Watermarks.watermark(100 * SEC, 5 * SEC)).isEqualTo(95 * SEC);
        assertThat(Watermarks.watermark(Watermarks.NO_WATERMARK, 5 * SEC)).isEqualTo(Watermarks.NO_WATERMARK);
    }

    @Test
    void eventIsLateOnlyWhenItsWindowIsClosed() {
        long watermark = 60 * SEC;    // window [0, 60s) is closed
        assertThat(Watermarks.isLate(59 * SEC, windows, watermark)).isTrue();
        assertThat(Watermarks.isLate(60 * SEC, windows, watermark)).isFalse();
    }

    @Test
    void trackerKeepsMaximumAndAppliesLateness() {
        WatermarkTracker tracker = new WatermarkTracker(new WindowConfig(Duration.ofSeconds(60), Duration.ofSeconds(5)));
        assertThat(tracker.watermark()).isEqualTo(Watermarks.NO_WATERMARK);
        assertThat(tracker.isLate(0)).isFalse();

        tracker.observe(64 * SEC);
        assertThat(tracker.isLate(30 * SEC)).as("watermark 59s, window [0,60s) still open").isFalse();

        tracker.observe(65 * SEC);
        assertThat(tracker.watermark()).isEqualTo(60 * SEC);
        assertThat(tracker.isLate(30 * SEC)).as("window [0,60s) closed").isTrue();

        tracker.observe(10 * SEC);   // an older event does not move the watermark back
        assertThat(tracker.watermark()).isEqualTo(60 * SEC);
        assertThat(tracker.isWindowClosed(120 * SEC)).isFalse();
    }

    @Test
    void zeroLatenessClosesWindowAtFirstEventOfNextWindow() {
        WatermarkTracker tracker = new WatermarkTracker(new WindowConfig(Duration.ofSeconds(60), Duration.ZERO));
        tracker.observe(60 * SEC - 1);
        assertThat(tracker.isLate(0)).isFalse();
        tracker.observe(60 * SEC);
        assertThat(tracker.isLate(0)).isTrue();
    }
}
