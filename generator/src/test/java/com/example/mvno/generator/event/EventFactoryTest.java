package com.example.mvno.generator.event;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.mvno.common.codec.EventCodec;
import com.example.mvno.common.model.EventType;
import com.example.mvno.common.model.RejectReason;
import com.example.mvno.common.model.TrafficEvent;
import com.example.mvno.common.process.EventProcessor;
import com.example.mvno.common.process.ProcessingResult;
import com.example.mvno.common.reference.ReferenceData;
import com.example.mvno.common.run.TypeTotals;
import com.example.mvno.generator.TestScenarios;
import com.example.mvno.generator.event.EventFactory.GeneratedEvent;
import com.example.mvno.generator.expected.ExpectedTotals;
import com.example.mvno.generator.scenario.Scenario;
import java.util.EnumMap;
import java.util.Map;
import java.util.SplittableRandom;
import org.junit.jupiter.api.Test;

class EventFactoryTest {

    private static final long T0 = 1_767_261_600_000_000L; // 2026-01-01T10:00:00Z
    private final EventCodec codec = new EventCodec();

    @Test
    void validEventsAreRatedWithExactSizesAndConsistentTimes() {
        Scenario scenario = TestScenarios.constant(1000, "PT10S", 0);
        EventFactory factory = new EventFactory(scenario, codec, new SplittableRandom(1));
        EventProcessor processor = processor(scenario);
        Map<EventType, Integer> types = new EnumMap<>(EventType.class);
        for (int id = 1; id <= 20_000; id++) {
            long scheduled = T0 + id * 1_000L;
            GeneratedEvent g = factory.create(id, scheduled);
            assertThat(g.intendedReject()).isNull();
            TrafficEvent e = codec.decodeTrafficEvent(g.payload());
            assertThat(e.eventId()).isEqualTo(id);
            assertThat(e.scheduledSendTime()).isEqualTo(scheduled);
            assertThat(e.eventTime()).isBetween(scheduled - 1_000_000, scheduled).isEqualTo(g.eventTimeMicros());
            assertThat(e.msisdn()).isEqualTo(g.msisdn()).isNotEqualTo(ReferenceData.msisdnOf(0));
            assertThat(processor.process(g.payload())).isInstanceOf(ProcessingResult.Rated.class);
            switch (e.type()) {
                case VOICE -> assertThat(g.payload()).hasSize(512);
                case SMS -> assertThat(g.payload().length).isBetween(400, 640);
                case DATA -> assertThat(g.payload().length).isBetween(400, 2048);
            }
            types.merge(e.type(), 1, Integer::sum);
        }
        assertThat(types.get(EventType.VOICE) / 20_000.0).isBetween(0.28, 0.32);
        assertThat(types.get(EventType.SMS) / 20_000.0).isBetween(0.38, 0.42);
    }

    @Test
    void invalidEventsCoverEveryRejectReasonAsIntended() {
        Scenario scenario = TestScenarios.constant(1000, "PT10S", 0.2);
        EventFactory factory = new EventFactory(scenario, codec, new SplittableRandom(2));
        ExpectedTotals totals = new ExpectedTotals(processor(scenario), 12);
        int n = 20_000;
        int invalid = 0;
        for (int id = 1; id <= n; id++) {
            GeneratedEvent g = factory.create(id, T0 + id * 1_000L);
            totals.addTraffic(g, 0);
            if (g.intendedReject() != null) {
                invalid++;
            }
        }
        assertThat(totals.rejectMismatches()).isZero();
        assertThat(invalid / (double) n).isBetween(0.19, 0.21);
        assertThat(totals.validEvents()).isEqualTo(n - invalid);
        for (RejectReason reason : RejectReason.values()) {
            // equal weights: each reason ~ 20 % of the invalid events
            assertThat(totals.rejected().get(reason) / (double) invalid).as(reason.name()).isBetween(0.17, 0.23);
        }
        long typeTotal = totals.perType().values().stream().mapToLong(TypeTotals::events).sum();
        assertThat(typeTotal).isEqualTo(totals.validEvents());
        assertThat(totals.totalCostMicros()).isEqualTo(
                totals.perType().values().stream().mapToLong(TypeTotals::costMicros).sum());
    }

    @Test
    void sameSeedGivesIdenticalBytes() {
        Scenario scenario = TestScenarios.constant(1000, "PT10S", 0.05);
        EventFactory a = new EventFactory(scenario, codec, new SplittableRandom(3));
        EventFactory b = new EventFactory(scenario, codec, new SplittableRandom(3));
        for (int id = 1; id <= 1000; id++) {
            assertThat(a.create(id, T0 + id).payload()).isEqualTo(b.create(id, T0 + id).payload());
        }
    }

    private static EventProcessor processor(Scenario scenario) {
        return new EventProcessor(new EventCodec(), ReferenceData.generate(scenario.referenceDataConfig()));
    }
}
