package com.example.mvno.common.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.example.mvno.common.reference.PeakHours;
import com.example.mvno.common.reference.ReferenceDataConfig;
import com.example.mvno.common.window.WindowConfig;
import java.time.Duration;
import java.time.LocalTime;
import org.junit.jupiter.api.Test;

class ProcessingConfigTest {

    @Test
    void readsReferenceDataAndWindowAndIgnoresTheRest() {
        ProcessingConfig config = ProcessingConfig.parse("""
                name: x
                rate: { profile: { type: constant, rate: 10 } }
                subscribers: { count: 1000, zipfExponent: 0.6 }
                referenceData: { seed: 7, tariffPlanCount: 20, peakHours: { start: "09:00", end: "17:30" } }
                window: { size: PT30S, allowedLateness: PT2S }
                """);
        assertThat(config.referenceData()).isEqualTo(new ReferenceDataConfig(7, 1000, 20,
                new PeakHours(LocalTime.of(9, 0), LocalTime.of(17, 30))));
        assertThat(config.window()).isEqualTo(new WindowConfig(Duration.ofSeconds(30), Duration.ofSeconds(2)));
    }

    @Test
    void peakHoursDefault() {
        ProcessingConfig config = ProcessingConfig.parse("""
                subscribers: { count: 10 }
                referenceData: { seed: 1, tariffPlanCount: 2 }
                window: { size: PT60S, allowedLateness: PT5S }
                """);
        assertThat(config.referenceData().peakHours()).isEqualTo(PeakHours.DEFAULT);
    }

    @Test
    void missingSectionIsAnError() {
        assertThatThrownBy(() -> ProcessingConfig.parse("subscribers: { count: 10 }\nwindow: { size: PT60S, allowedLateness: PT5S }"))
                .hasMessageContaining("referenceData");
    }
}
