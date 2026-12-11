package com.example.mvno.generator.event;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.mvno.common.codec.EventCodec;
import com.example.mvno.common.model.ControlEvents;
import com.example.mvno.common.process.EventProcessor;
import com.example.mvno.common.process.ProcessingResult;
import com.example.mvno.common.reference.PeakHours;
import com.example.mvno.common.reference.ReferenceData;
import com.example.mvno.common.reference.ReferenceDataConfig;
import com.example.mvno.common.window.TumblingWindows;
import com.example.mvno.common.window.WatermarkTracker;
import com.example.mvno.common.window.WindowConfig;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;

class FlushEventsTest {

    private static final WindowConfig WINDOW = new WindowConfig(Duration.ofSeconds(60), Duration.ofSeconds(5));
    private static final long T0 = 1_767_261_600_000_000L; // window-aligned

    @Test
    void flushTimeIsBeyondLastWindowEndPlusLatenessInWholeMilliseconds() {
        long maxEventTime = T0 + 12_345_678;  // inside window [T0, T0 + 60 s)
        long flush = FlushEvents.flushEventTime(maxEventTime, WINDOW);
        assertThat(flush).isEqualTo(T0 + 60_000_000 + 5_000_000 + 1_000_000);
        assertThat(flush % 1_000).isZero();
    }

    @Test
    void flushEventClosesEveryTrafficWindowOfItsPartition() {
        TumblingWindows windows = WINDOW.windows();
        long maxEventTime = T0 + 59_999_999; // last microsecond of a window
        WatermarkTracker tracker = new WatermarkTracker(WINDOW);
        tracker.observe(maxEventTime);
        assertThat(tracker.isWindowClosed(windows.windowEnd(windows.windowStart(maxEventTime)))).isFalse();

        tracker.observe(FlushEvents.flushEventTime(maxEventTime, WINDOW));
        assertThat(tracker.isWindowClosed(windows.windowEnd(windows.windowStart(maxEventTime)))).isTrue();
        assertThat(tracker.isLate(maxEventTime)).isTrue();
    }

    @Test
    void oneValidFlushEventPerPartitionWithConsecutiveIds() {
        long flushTime = FlushEvents.flushEventTime(T0, WINDOW);
        List<FlushEvents.FlushEvent> events = FlushEvents.create(12, 1001, flushTime);
        EventCodec codec = new EventCodec();
        EventProcessor processor = new EventProcessor(codec,
                ReferenceData.generate(new ReferenceDataConfig(7, 100, 5, PeakHours.DEFAULT)));
        assertThat(events).hasSize(12);
        for (int p = 0; p < 12; p++) {
            FlushEvents.FlushEvent f = events.get(p);
            assertThat(f.partition()).isEqualTo(p);
            assertThat(f.event().eventId()).isEqualTo(1001 + p);
            assertThat(f.event().eventTime()).isEqualTo(flushTime);
            assertThat(ControlEvents.isFlush(f.event().msisdn())).isTrue();
            assertThat(processor.process(codec.encode(f.event()))).isInstanceOf(ProcessingResult.Rated.class);
        }
    }
}
