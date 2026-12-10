package com.example.mvno.common.kafka;

import com.example.mvno.common.codec.EventCodec;
import com.example.mvno.common.model.DeadLetter;
import com.example.mvno.common.model.RatedEvent;
import com.example.mvno.common.model.TrafficEvent;
import com.example.mvno.common.model.UsageAggregate;
import java.util.function.Function;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serializer;

/**
 * Kafka {@link Serializer}/{@link Deserializer} adapters over {@link EventCodec}. Shared by all variants:
 * Kafka Streams builds its {@code Serde} from them, Pekko Connectors and the plain clients take them directly.
 *
 * <p>The input topic {@code cdr-events} is consumed as raw {@code byte[]} by every pipeline (decoding happens in
 * {@link com.example.mvno.common.process.EventProcessor}), so malformed input is handled identically.
 */
public final class JsonSerdes {

    private final EventCodec codec;

    public JsonSerdes(EventCodec codec) {
        this.codec = codec;
    }

    public Serializer<TrafficEvent> trafficEventSerializer() {
        return (topic, event) -> event == null ? null : codec.encode(event);
    }

    public Deserializer<TrafficEvent> trafficEventDeserializer() {
        return deserializer(codec::decodeTrafficEvent);
    }

    public Serializer<RatedEvent> ratedEventSerializer() {
        return (topic, event) -> event == null ? null : codec.encode(event);
    }

    public Deserializer<RatedEvent> ratedEventDeserializer() {
        return deserializer(codec::decodeRatedEvent);
    }

    public Serializer<UsageAggregate> usageAggregateSerializer() {
        return (topic, aggregate) -> aggregate == null ? null : codec.encode(aggregate);
    }

    public Deserializer<UsageAggregate> usageAggregateDeserializer() {
        return deserializer(codec::decodeUsageAggregate);
    }

    public Serializer<DeadLetter> deadLetterSerializer() {
        return (topic, deadLetter) -> deadLetter == null ? null : codec.encode(deadLetter);
    }

    public Deserializer<DeadLetter> deadLetterDeserializer() {
        return deserializer(codec::decodeDeadLetter);
    }

    private static <T> Deserializer<T> deserializer(Function<byte[], T> decode) {
        // null value = tombstone; passed through as null like Kafka's built-in deserializers do
        return (topic, bytes) -> bytes == null ? null : decode.apply(bytes);
    }
}
