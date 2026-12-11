package com.example.mvno.collector;

import static org.assertj.core.api.Assertions.assertThat;

import org.HdrHistogram.Histogram;
import org.junit.jupiter.api.Test;

class LatencyRecorderTest {

    private static final long WARM_UP_END = 10_000_000;

    @Test
    void latencyIsReceiveMinusScheduledSendTime() {
        LatencyRecorder r = new LatencyRecorder(WARM_UP_END);
        r.record(20_000_000 + 1_500, 20_000_000);
        r.record(20_000_000 + 250_000, 20_000_000);
        Histogram all = r.afterWarmUp();
        assertThat(all.getTotalCount()).isEqualTo(2);
        assertThat(all.getMinValue()).isEqualTo(all.lowestEquivalentValue(1_500));
        assertThat(all.getMaxValue()).isEqualTo(all.highestEquivalentValue(250_000));
    }

    @Test
    void warmUpIsDecidedByTheScheduledTimeAndStaysInTheIntervals() {
        LatencyRecorder r = new LatencyRecorder(WARM_UP_END);
        r.record(WARM_UP_END + 5_000, WARM_UP_END - 1);      // intended in the warm-up, received after it
        r.record(WARM_UP_END + 5_000, WARM_UP_END);          // first event after the warm-up
        assertThat(r.afterWarmUp().getTotalCount()).isEqualTo(1);
        assertThat(r.closeInterval().getTotalCount()).isEqualTo(2);
    }

    @Test
    void closingAnIntervalStartsAnEmptyOne() {
        LatencyRecorder r = new LatencyRecorder(0);
        r.record(1_000, 0);
        assertThat(r.closeInterval().getTotalCount()).isEqualTo(1);
        assertThat(r.closeInterval().getTotalCount()).isZero();
        assertThat(r.afterWarmUp().getTotalCount()).isEqualTo(1);
    }

    @Test
    void negativeLatencyIsCountedNotRecordedAndHugeValuesAreClipped() {
        LatencyRecorder r = new LatencyRecorder(0);
        r.record(1_000, 2_000);
        r.record(DurationRecorder.MAX_MICROS * 2, 0);
        assertThat(r.negative()).isEqualTo(1);
        assertThat(r.clipped()).isEqualTo(1);
        assertThat(r.afterWarmUp().getTotalCount()).isEqualTo(1);
        assertThat(r.afterWarmUp().getMaxValue())
                .isEqualTo(r.afterWarmUp().highestEquivalentValue(DurationRecorder.MAX_MICROS));
    }
}
