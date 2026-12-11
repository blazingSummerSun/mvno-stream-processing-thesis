package com.example.mvno.common.model;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.mvno.common.reference.PeakHours;
import com.example.mvno.common.reference.ReferenceData;
import com.example.mvno.common.reference.ReferenceDataConfig;
import org.junit.jupiter.api.Test;

class ControlEventsTest {

    @Test
    void flushSubscriberIsIndexZeroAndExistsInEveryReferenceData() {
        assertThat(ControlEvents.FLUSH_MSISDN).isEqualTo("999000000000");
        assertThat(ControlEvents.isFlush("999000000000")).isTrue();
        assertThat(ControlEvents.isFlush("999000000001")).isFalse();
        assertThat(ControlEvents.isFlush(null)).isFalse();
        ReferenceData smallest = ReferenceData.generate(new ReferenceDataConfig(1, 1, 1, PeakHours.DEFAULT));
        assertThat(smallest.subscriber(ControlEvents.FLUSH_MSISDN)).isPresent();
    }
}
