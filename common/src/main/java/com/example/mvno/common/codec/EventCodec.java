package com.example.mvno.common.codec;

import com.example.mvno.common.model.DeadLetter;
import com.example.mvno.common.model.RatedEvent;
import com.example.mvno.common.model.TrafficEvent;
import com.example.mvno.common.model.UsageAggregate;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.MapperFeature;
import tools.jackson.databind.ObjectReader;
import tools.jackson.databind.ObjectWriter;
import tools.jackson.databind.json.JsonMapper;

/**
 * JSON codec (Jackson 3) shared by all pipeline variants, the generator and the collector.
 * Immutable and thread-safe; create one instance per process.
 *
 * <p>All mapper features that influence the result are set explicitly, so the format does not depend on
 * Jackson defaults: properties in declaration order, unknown properties and null for primitives rejected.
 */
public final class EventCodec {

    private final ObjectReader trafficEventReader;
    private final ObjectReader ratedEventReader;
    private final ObjectReader usageAggregateReader;
    private final ObjectReader deadLetterReader;
    private final ObjectWriter writer;

    public EventCodec() {
        JsonMapper mapper = JsonMapper.builder()
                .disable(MapperFeature.SORT_PROPERTIES_ALPHABETICALLY)
                .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
                .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                .build();
        this.trafficEventReader = mapper.readerFor(TrafficEvent.class);
        this.ratedEventReader = mapper.readerFor(RatedEvent.class);
        this.usageAggregateReader = mapper.readerFor(UsageAggregate.class);
        this.deadLetterReader = mapper.readerFor(DeadLetter.class);
        this.writer = mapper.writer();
    }

    public byte[] encode(TrafficEvent event) {
        return write(event);
    }

    public byte[] encode(RatedEvent event) {
        return write(event);
    }

    public byte[] encode(UsageAggregate aggregate) {
        return write(aggregate);
    }

    public byte[] encode(DeadLetter deadLetter) {
        return write(deadLetter);
    }

    public TrafficEvent decodeTrafficEvent(byte[] bytes) {
        return read(trafficEventReader, bytes);
    }

    public RatedEvent decodeRatedEvent(byte[] bytes) {
        return read(ratedEventReader, bytes);
    }

    public UsageAggregate decodeUsageAggregate(byte[] bytes) {
        return read(usageAggregateReader, bytes);
    }

    public DeadLetter decodeDeadLetter(byte[] bytes) {
        return read(deadLetterReader, bytes);
    }

    /**
     * Returns a copy of {@code event} whose padding makes the whole serialized message exactly
     * {@code targetSizeBytes} long. If the message without padding is already larger, the padding is empty
     * (the message is then larger than the target).
     */
    public TrafficEvent padToSize(TrafficEvent event, int targetSizeBytes) {
        TrafficEvent unpadded = event.withPadding("");
        int baseSize = encode(unpadded).length;
        int paddingLength = Math.max(0, targetSizeBytes - baseSize);
        // 'x' is plain ASCII: one byte in UTF-8 and never escaped in JSON, so the size is exact.
        return unpadded.withPadding("x".repeat(paddingLength));
    }

    private byte[] write(Object value) {
        try {
            return writer.writeValueAsBytes(value);
        } catch (JacksonException e) {
            throw new CodecException("Cannot encode " + value.getClass().getSimpleName() + ": "
                    + e.getOriginalMessage(), e);
        }
    }

    private static <T> T read(ObjectReader reader, byte[] bytes) {
        if (bytes == null) {
            throw new CodecException("Cannot decode null payload", null);
        }
        try {
            T value = reader.readValue(bytes);
            if (value == null) {
                throw new CodecException("Payload is JSON null", null);
            }
            return value;
        } catch (JacksonException e) {
            throw new CodecException(e.getOriginalMessage(), e);
        }
    }
}
