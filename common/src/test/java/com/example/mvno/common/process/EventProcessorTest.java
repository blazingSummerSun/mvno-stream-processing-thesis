package com.example.mvno.common.process;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.mvno.common.TestEvents;
import com.example.mvno.common.codec.EventCodec;
import com.example.mvno.common.model.DeadLetter;
import com.example.mvno.common.model.RatedEvent;
import com.example.mvno.common.model.RejectReason;
import com.example.mvno.common.model.TrafficEvent;
import com.example.mvno.common.rating.Rater;
import com.example.mvno.common.reference.PeakHours;
import com.example.mvno.common.reference.ReferenceData;
import com.example.mvno.common.reference.ReferenceDataConfig;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class EventProcessorTest {

    private final EventCodec codec = new EventCodec();
    private final ReferenceData referenceData =
            ReferenceData.generate(new ReferenceDataConfig(7, 1_000, 4, PeakHours.DEFAULT));
    private final EventProcessor processor = new EventProcessor(codec, referenceData);

    @Test
    void validEventIsRated() {
        TrafficEvent event = TestEvents.voice(90);   // subscriber 42 exists
        ProcessingResult result = processor.process(codec.encode(event));

        int planId = referenceData.subscriber(event.msisdn()).orElseThrow().tariffPlanId();
        RatedEvent expected = new Rater(PeakHours.DEFAULT).rate(event, referenceData.tariffPlan(planId));
        assertThat(result).isEqualTo(new ProcessingResult.Rated(expected));
    }

    @Test
    void malformedPayloadIsRejected() {
        byte[] payload = "{oops".getBytes(StandardCharsets.UTF_8);
        DeadLetter deadLetter = rejected(processor.process(payload));
        assertThat(deadLetter.reason()).isEqualTo(RejectReason.MALFORMED_PAYLOAD);
        assertThat(deadLetter.eventId()).isZero();
        assertThat(deadLetter.payload()).isEqualTo(payload);
        assertThat(deadLetter.detail()).hasSizeLessThanOrEqualTo(256);
    }

    @Test
    void nullPayloadIsRejected() {
        assertThat(rejected(processor.process(null)).reason()).isEqualTo(RejectReason.MALFORMED_PAYLOAD);
    }

    @Test
    void invalidEventIsRejectedWithValidatorReason() {
        byte[] payload = codec.encode(TestEvents.sms(0));
        DeadLetter deadLetter = rejected(processor.process(payload));
        assertThat(deadLetter.reason()).isEqualTo(RejectReason.OUT_OF_RANGE);
        assertThat(deadLetter.eventId()).isEqualTo(2);
        assertThat(deadLetter.payload()).isEqualTo(payload);
    }

    @Test
    void unknownSubscriberIsRejected() {
        TrafficEvent base = TestEvents.data(10);
        TrafficEvent unknown = new TrafficEvent(base.eventId(), base.type(), ReferenceData.msisdnOf(1_000),
                ReferenceData.imsiOf(1_000), base.cellId(), base.eventTime(), base.scheduledSendTime(), 0, 10, 0, "");
        DeadLetter deadLetter = rejected(processor.process(codec.encode(unknown)));
        assertThat(deadLetter.reason()).isEqualTo(RejectReason.UNKNOWN_SUBSCRIBER);
        assertThat(deadLetter.eventId()).isEqualTo(3);
    }

    private static DeadLetter rejected(ProcessingResult result) {
        assertThat(result).isInstanceOf(ProcessingResult.Rejected.class);
        return ((ProcessingResult.Rejected) result).deadLetter();
    }
}
