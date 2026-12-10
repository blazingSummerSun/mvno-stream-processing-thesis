package com.example.mvno.common.rating;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.mvno.common.TestEvents;
import com.example.mvno.common.model.RatedEvent;
import com.example.mvno.common.model.TrafficEvent;
import com.example.mvno.common.reference.PeakHours;
import com.example.mvno.common.reference.TariffPlan;
import java.time.LocalTime;
import org.junit.jupiter.api.Test;

class RaterTest {

    private static final TariffPlan PLAN = new TariffPlan(3, "PLAN-3", 120_000, 50_000, 10_000, 25);
    private static final PeakHours NO_PEAK = new PeakHours(LocalTime.NOON, LocalTime.NOON);

    private final Rater offPeak = new Rater(NO_PEAK);
    private final Rater peak = new Rater(PeakHours.DEFAULT);   // TestEvents.T0 is 10:00 UTC

    @Test
    void voiceIsPerSecondRoundedUp() {
        assertThat(offPeak.cost(TestEvents.voice(60), PLAN)).isEqualTo(120_000);
        assertThat(offPeak.cost(TestEvents.voice(1), PLAN)).isEqualTo(2_000);
        assertThat(offPeak.cost(TestEvents.voice(7), PLAN)).isEqualTo(14_000);
        TariffPlan odd = new TariffPlan(0, "ODD", 100_001, 0, 0, 0);
        assertThat(offPeak.cost(TestEvents.voice(1), odd)).isEqualTo(1_667);   // 1666.68 -> 1667
    }

    @Test
    void smsIsPerMessage() {
        assertThat(offPeak.cost(TestEvents.sms(3), PLAN)).isEqualTo(150_000);
    }

    @Test
    void dataIsPerStartedMib() {
        assertThat(offPeak.cost(TestEvents.data(1), PLAN)).isEqualTo(10_000);
        assertThat(offPeak.cost(TestEvents.data(1024 * 1024), PLAN)).isEqualTo(10_000);
        assertThat(offPeak.cost(TestEvents.data(1024 * 1024 + 1), PLAN)).isEqualTo(20_000);
    }

    @Test
    void peakSurchargeIsAppliedAndRoundedUp() {
        assertThat(peak.cost(TestEvents.sms(3), PLAN)).isEqualTo(187_500);
        assertThat(peak.cost(TestEvents.voice(1), new TariffPlan(0, "ODD", 60, 0, 0, 33))).isEqualTo(2); // 1.33
    }

    @Test
    void peakBoundaryUsesEventTime() {
        long eightOClock = TestEvents.T0 - 2 * 3_600_000_000L;
        TrafficEvent before = withEventTime(TestEvents.sms(1), eightOClock - 1);
        TrafficEvent at = withEventTime(TestEvents.sms(1), eightOClock);
        assertThat(peak.cost(before, PLAN)).isEqualTo(50_000);
        assertThat(peak.cost(at, PLAN)).isEqualTo(62_500);
    }

    @Test
    void rateCopiesEventFieldsAndPlan() {
        TrafficEvent event = TestEvents.data(5_000);
        RatedEvent rated = offPeak.rate(event, PLAN);
        assertThat(rated).isEqualTo(new RatedEvent(event.eventId(), event.type(), event.msisdn(),
                event.eventTime(), event.scheduledSendTime(), 0, 5_000, 0, 3, 10_000));
    }

    @Test
    void isDeterministic() {
        TrafficEvent event = TestEvents.voice(123);
        assertThat(new Rater(PeakHours.DEFAULT).rate(event, PLAN)).isEqualTo(peak.rate(event, PLAN));
    }

    private static TrafficEvent withEventTime(TrafficEvent e, long eventTime) {
        return new TrafficEvent(e.eventId(), e.type(), e.msisdn(), e.imsi(), e.cellId(), eventTime,
                e.scheduledSendTime(), e.durationSec(), e.bytes(), e.smsCount(), e.padding());
    }
}
