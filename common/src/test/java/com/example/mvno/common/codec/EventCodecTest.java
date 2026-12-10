package com.example.mvno.common.codec;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.example.mvno.common.TestEvents;
import com.example.mvno.common.model.DeadLetter;
import com.example.mvno.common.model.EventType;
import com.example.mvno.common.model.RatedEvent;
import com.example.mvno.common.model.RejectReason;
import com.example.mvno.common.model.TrafficEvent;
import com.example.mvno.common.model.UsageAggregate;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class EventCodecTest {

    private final EventCodec codec = new EventCodec();

    @Test
    void trafficEventRoundTrip() {
        TrafficEvent event = TestEvents.voice(90).withPadding("xxxx");
        assertThat(codec.decodeTrafficEvent(codec.encode(event))).isEqualTo(event);
    }

    @Test
    void ratedEventRoundTrip() {
        RatedEvent event = new RatedEvent(7, EventType.DATA, "999000000001", 10, 20, 0, 5_000, 0, 3, 1_234);
        assertThat(codec.decodeRatedEvent(codec.encode(event))).isEqualTo(event);
    }

    @Test
    void usageAggregateRoundTrip() {
        UsageAggregate aggregate = new UsageAggregate("999000000001", 0, 60_000_000, 3, 120, 4_096, 2, 999);
        assertThat(codec.decodeUsageAggregate(codec.encode(aggregate))).isEqualTo(aggregate);
    }

    @Test
    void deadLetterRoundTripKeepsOriginalBytes() {
        byte[] payload = {0, 1, 2, (byte) 0xFF};
        DeadLetter deadLetter = DeadLetter.of(5, RejectReason.OUT_OF_RANGE, "bad", payload);
        DeadLetter decoded = codec.decodeDeadLetter(codec.encode(deadLetter));
        assertThat(decoded).isEqualTo(deadLetter);
        assertThat(decoded.payload()).containsExactly(payload);
    }

    @Test
    void jsonFormatIsStable() {
        String json = new String(codec.encode(TestEvents.sms(2)), StandardCharsets.UTF_8);
        assertThat(json).isEqualTo("{\"eventId\":2,\"type\":\"SMS\",\"msisdn\":\"999000000042\","
                + "\"imsi\":\"001010000000042\",\"cellId\":\"cell-1\",\"eventTime\":1767261600000000,"
                + "\"scheduledSendTime\":1767261600001000,\"durationSec\":0,\"bytes\":0,\"smsCount\":2,"
                + "\"padding\":\"\"}");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "not json",
            "{\"eventId\":1,\"type\":\"FAX\"}",
            "{\"eventId\":null}",
            "{\"eventId\":\"abc\"}",
            "{\"unknownField\":1}",
            "{\"eventId\":1} trailing",
            "null"
    })
    void malformedPayloadThrowsCodecException(String payload) {
        assertThatThrownBy(() -> codec.decodeTrafficEvent(payload.getBytes(StandardCharsets.UTF_8)))
                .isInstanceOf(CodecException.class);
    }

    @Test
    void nullPayloadThrowsCodecException() {
        assertThatThrownBy(() -> codec.decodeTrafficEvent(null)).isInstanceOf(CodecException.class);
    }

    @ParameterizedTest
    @ValueSource(ints = {300, 512, 1_000, 4_096})
    void padToSizeGivesExactSerializedSize(int targetSize) {
        TrafficEvent padded = codec.padToSize(TestEvents.data(1_000), targetSize);
        assertThat(codec.encode(padded)).hasSize(targetSize);
    }

    @Test
    void padToSizeBelowBaseSizeGivesEmptyPadding() {
        TrafficEvent padded = codec.padToSize(TestEvents.data(1_000), 10);
        assertThat(padded.padding()).isEmpty();
    }
}
