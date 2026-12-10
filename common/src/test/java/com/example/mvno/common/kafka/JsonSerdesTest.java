package com.example.mvno.common.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.mvno.common.TestEvents;
import com.example.mvno.common.codec.EventCodec;
import com.example.mvno.common.model.DeadLetter;
import com.example.mvno.common.model.EventType;
import com.example.mvno.common.model.RatedEvent;
import com.example.mvno.common.model.RejectReason;
import com.example.mvno.common.model.TrafficEvent;
import com.example.mvno.common.model.UsageAggregate;
import org.junit.jupiter.api.Test;

class JsonSerdesTest {

    private final EventCodec codec = new EventCodec();
    private final JsonSerdes serdes = new JsonSerdes(codec);

    @Test
    void trafficEventUsesCodecBytes() {
        TrafficEvent event = TestEvents.voice(30);
        byte[] bytes = serdes.trafficEventSerializer().serialize("t", event);
        assertThat(bytes).isEqualTo(codec.encode(event));
        assertThat(serdes.trafficEventDeserializer().deserialize("t", bytes)).isEqualTo(event);
    }

    @Test
    void ratedEventRoundTrip() {
        RatedEvent event = new RatedEvent(1, EventType.SMS, "999000000001", 1, 2, 0, 0, 1, 0, 50);
        byte[] bytes = serdes.ratedEventSerializer().serialize("t", event);
        assertThat(serdes.ratedEventDeserializer().deserialize("t", bytes)).isEqualTo(event);
    }

    @Test
    void usageAggregateRoundTrip() {
        UsageAggregate aggregate = new UsageAggregate("999000000001", 0, 60, 1, 0, 0, 1, 50);
        byte[] bytes = serdes.usageAggregateSerializer().serialize("t", aggregate);
        assertThat(serdes.usageAggregateDeserializer().deserialize("t", bytes)).isEqualTo(aggregate);
    }

    @Test
    void deadLetterRoundTrip() {
        DeadLetter deadLetter = DeadLetter.of(0, RejectReason.MALFORMED_PAYLOAD, "x", new byte[] {1});
        byte[] bytes = serdes.deadLetterSerializer().serialize("t", deadLetter);
        assertThat(serdes.deadLetterDeserializer().deserialize("t", bytes)).isEqualTo(deadLetter);
    }

    @Test
    void nullIsPassedThrough() {
        assertThat(serdes.ratedEventSerializer().serialize("t", null)).isNull();
        assertThat(serdes.ratedEventDeserializer().deserialize("t", null)).isNull();
    }
}
