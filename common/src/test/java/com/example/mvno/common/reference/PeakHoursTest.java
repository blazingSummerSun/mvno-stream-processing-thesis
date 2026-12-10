package com.example.mvno.common.reference;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.time.LocalTime;
import java.time.temporal.ChronoUnit;
import org.junit.jupiter.api.Test;

class PeakHoursTest {

    private static long micros(String instant) {
        return ChronoUnit.MICROS.between(Instant.EPOCH, Instant.parse(instant));
    }

    @Test
    void defaultIsEightToTwentyUtcHalfOpen() {
        PeakHours peak = PeakHours.DEFAULT;
        assertThat(peak.isPeak(micros("2026-01-01T07:59:59.999999Z"))).isFalse();
        assertThat(peak.isPeak(micros("2026-01-01T08:00:00Z"))).isTrue();
        assertThat(peak.isPeak(micros("2026-01-01T19:59:59.999999Z"))).isTrue();
        assertThat(peak.isPeak(micros("2026-01-01T20:00:00Z"))).isFalse();
    }

    @Test
    void periodAcrossMidnight() {
        PeakHours night = new PeakHours(LocalTime.of(22, 0), LocalTime.of(6, 0));
        assertThat(night.isPeak(micros("2026-01-01T23:00:00Z"))).isTrue();
        assertThat(night.isPeak(micros("2026-01-02T05:59:59Z"))).isTrue();
        assertThat(night.isPeak(micros("2026-01-02T06:00:00Z"))).isFalse();
        assertThat(night.isPeak(micros("2026-01-02T12:00:00Z"))).isFalse();
    }

    @Test
    void equalStartAndEndMeansNoPeak() {
        PeakHours none = new PeakHours(LocalTime.NOON, LocalTime.NOON);
        assertThat(none.isPeak(micros("2026-01-01T12:00:00Z"))).isFalse();
    }

    @Test
    void timesBeforeEpochWork() {
        assertThat(PeakHours.DEFAULT.isPeak(micros("1969-12-31T10:00:00Z"))).isTrue();
    }
}
