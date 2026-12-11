package com.example.mvno.baseline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.example.mvno.common.codec.EventCodec;
import com.example.mvno.common.model.EventType;
import com.example.mvno.common.model.RejectReason;
import com.example.mvno.common.model.TrafficEvent;
import com.example.mvno.common.process.EventProcessor;
import com.example.mvno.common.reference.PeakHours;
import com.example.mvno.common.reference.ReferenceData;
import com.example.mvno.common.reference.ReferenceDataConfig;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class BaselinePipelineTest {

    private static final long T0 = 1_767_261_600_000_000L;
    private static final TopicPartition P0 = new TopicPartition("cdr-events", 0);
    private static final TopicPartition P3 = new TopicPartition("cdr-events", 3);
    private static final BaselineConfig CONFIG = new BaselineConfig("unused", Path.of("unused.yaml"),
            "pipeline-baseline", "cdr-events", "rated-events", "dead-letter", 0);

    private final EventCodec codec = new EventCodec();
    private final EventProcessor processor = new EventProcessor(codec,
            ReferenceData.generate(new ReferenceDataConfig(7, 100, 5, PeakHours.DEFAULT)));
    private MockConsumer<byte[], byte[]> consumer;

    @BeforeEach
    void setUp() {
        consumer = new MockConsumer<>("earliest");
        consumer.assign(List.of(P0, P3));
        consumer.updateBeginningOffsets(Map.of(P0, 0L, P3, 0L));
    }

    private byte[] sms(long id, int subscriber) {
        String msisdn = ReferenceData.msisdnOf(subscriber);
        return codec.encode(new TrafficEvent(id, EventType.SMS, msisdn, "00101" + msisdn.substring(2), "cell-1", T0,
                T0 + 1_000, 0, 0, 1, ""));
    }

    private void add(TopicPartition tp, long offset, byte[] value) {
        consumer.addRecord(new ConsumerRecord<>(tp.topic(), tp.partition(), offset, T0 / 1_000 + offset,
                TimestampType.CREATE_TIME, 12, value.length, "k".getBytes(StandardCharsets.US_ASCII), value,
                new RecordHeaders(), Optional.empty()));
    }

    private BaselinePipeline pipeline(MockProducer<byte[], byte[]> producer) {
        return new BaselinePipeline(consumer, producer, processor, codec, CONFIG, new SimpleMeterRegistry());
    }

    @Test
    void routesRatedEventsAndDeadLettersKeepsKeyAndTimestampAndCommitsAfterSending() {
        MockProducer<byte[], byte[]> producer =
                new MockProducer<>(true, null, new ByteArraySerializer(), new ByteArraySerializer());
        add(P0, 0, sms(1, 5));
        add(P0, 1, "{broken".getBytes(StandardCharsets.UTF_8));
        add(P3, 0, sms(3, 500)); // unknown subscriber (100 in the reference data)

        assertThat(pipeline(producer).pollOnce()).isEqualTo(3);

        List<ProducerRecord<byte[], byte[]>> sent = producer.history(); // partitions in any order, offsets in order
        List<ProducerRecord<byte[], byte[]>> rated = sent.stream().filter(r -> r.topic().equals("rated-events")).toList();
        List<ProducerRecord<byte[], byte[]>> dead = sent.stream().filter(r -> r.topic().equals("dead-letter")).toList();
        assertThat(rated).hasSize(1);
        assertThat(dead).hasSize(2);
        assertThat(codec.decodeRatedEvent(rated.getFirst().value()).eventId()).isEqualTo(1);
        assertThat(rated.getFirst().key()).isEqualTo("k".getBytes(StandardCharsets.US_ASCII));
        assertThat(rated.getFirst().timestamp()).isEqualTo(T0 / 1_000);
        assertThat(dead).extracting(r -> codec.decodeDeadLetter(r.value()).reason())
                .containsExactlyInAnyOrder(RejectReason.MALFORMED_PAYLOAD, RejectReason.UNKNOWN_SUBSCRIBER);

        Map<TopicPartition, OffsetAndMetadata> committed = consumer.committed(Set.of(P0, P3));
        assertThat(committed.get(P0).offset()).isEqualTo(2);
        assertThat(committed.get(P3).offset()).isEqualTo(1);
    }

    @Test
    void failedSendIsNotCommitted() {
        // The broker rejects the records asynchronously: flush() completes them with an error.
        MockProducer<byte[], byte[]> producer =
                new MockProducer<>(false, null, new ByteArraySerializer(), new ByteArraySerializer()) {
                    @Override
                    public synchronized void flush() {
                        while (errorNext(new RuntimeException("broker down"))) {
                            // complete every pending send with the error
                        }
                    }
                };
        add(P0, 0, sms(1, 5));
        assertThatThrownBy(() -> pipeline(producer).pollOnce()).hasMessageContaining("offsets not committed");
        assertThat(consumer.committed(Set.of(P0))).doesNotContainKey(P0);
    }

    @Test
    void emptyPollDoesNothing() {
        MockProducer<byte[], byte[]> producer =
                new MockProducer<>(true, null, new ByteArraySerializer(), new ByteArraySerializer());
        assertThat(pipeline(producer).pollOnce()).isZero();
        assertThat(producer.history()).isEmpty();
    }
}
