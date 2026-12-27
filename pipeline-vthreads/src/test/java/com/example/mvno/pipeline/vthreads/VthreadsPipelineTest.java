package com.example.mvno.pipeline.vthreads;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.example.mvno.common.codec.EventCodec;
import com.example.mvno.common.model.EventType;
import com.example.mvno.common.model.TrafficEvent;
import com.example.mvno.common.process.EventProcessor;
import com.example.mvno.common.reference.PeakHours;
import com.example.mvno.common.reference.ReferenceData;
import com.example.mvno.common.reference.ReferenceDataConfig;
import com.example.mvno.common.window.WindowConfig;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Future;
import java.util.concurrent.StructuredTaskScope;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class VthreadsPipelineTest {
    private static final TopicPartition FIRST = new TopicPartition("cdr-events", 0);
    private static final TopicPartition SECOND = new TopicPartition("cdr-events", 1);
    private final MockConsumer<byte[], byte[]> consumer = new MockConsumer<>("earliest");
    private final EventCodec codec = new EventCodec();
    private final VthreadsConfig config = VthreadsConfig.fromEnv(Map.of("PIPELINE_SCENARIO", "test.yaml"));
    private final EventProcessor processor = new EventProcessor(codec,
            ReferenceData.generate(new ReferenceDataConfig(7, 3, 1, PeakHours.DEFAULT)));

    @BeforeEach
    void assign() {
        consumer.assign(List.of(FIRST, SECOND));
        consumer.updateBeginningOffsets(Map.of(FIRST, 0L, SECOND, 0L));
    }

    private VthreadsPipeline pipeline(MockProducer<byte[], byte[]> producer) {
        return new VthreadsPipeline(consumer, producer, processor, codec, WindowConfig.DEFAULT,
                config, new SimpleMeterRegistry());
    }

    private void add(TopicPartition partition, int offset, int id, long seconds) {
        int subscriber = partition.partition() + 1;
        String number = ReferenceData.msisdnOf(subscriber);
        long time = seconds * 1_000_000;
        var event = new TrafficEvent(id, EventType.SMS, number, ReferenceData.imsiOf(subscriber),
                "cell", time, time, 0, 0, 1, "");
        byte[] key = number.getBytes(StandardCharsets.UTF_8);
        byte[] payload = codec.encode(event);
        consumer.addRecord(new ConsumerRecord<>(partition.topic(), partition.partition(), offset, time / 1000,
                TimestampType.CREATE_TIME, key.length, payload.length, key, payload, new RecordHeaders(), Optional.empty()));
    }

    @Test
    void virtualTasksKeepPartitionOrderAndOwnerCommitsAfterFlush() throws Exception {
        Thread owner = Thread.currentThread();
        var producer = new MockProducer<byte[], byte[]>(false, null, new ByteArraySerializer(), new ByteArraySerializer()) {
            @Override
            public synchronized Future<RecordMetadata> send(
                    ProducerRecord<byte[], byte[]> record, Callback callback) {
                assertThat(Thread.currentThread().isVirtual()).isTrue();
                return super.send(record, callback);
            }

            @Override
            public synchronized void flush() {
                assertThat(Thread.currentThread()).isSameAs(owner);
                assertThat(consumer.committed(Set.of(FIRST, SECOND))).isEmpty();
                super.flush();
            }
        };
        add(FIRST, 0, 1, 1);
        add(SECOND, 0, 2, 1);
        add(FIRST, 1, 3, 2);
        pipeline(producer).pollOnce();
        assertThat(producer.history().stream().map(r -> codec.decodeRatedEvent(r.value()).eventId()))
                .containsSubsequence(1L, 3L).hasSize(3);
        var offsets = consumer.committed(Set.of(FIRST, SECOND));
        assertThat(offsets.get(FIRST).offset()).isEqualTo(2);
        assertThat(offsets.get(SECOND).offset()).isEqualTo(1);
    }

    @Test
    void synchronousSendFailureAbortsScopeBeforeCommit() {
        var producer = new MockProducer<byte[], byte[]>(true, null, new ByteArraySerializer(), new ByteArraySerializer());
        producer.sendException = new IllegalStateException("producer closed");
        add(FIRST, 0, 1, 1);
        add(SECOND, 0, 2, 1);

        assertThatThrownBy(pipeline(producer)::pollOnce)
                .isInstanceOf(StructuredTaskScope.FailedException.class).hasRootCauseMessage("producer closed");
        assertThat(consumer.committed(Set.of(FIRST, SECOND))).isEmpty();
    }

    @Test
    void partialFailureOfAggregateLeavesEntirePollUncommitted() {
        var producer = new MockProducer<byte[], byte[]>(false, null, new ByteArraySerializer(), new ByteArraySerializer()) {
            @Override
            public synchronized void flush() {
                for (var sent : history()) {
                    if (sent.topic().equals(config.aggregatesTopic())) {
                        assertThat(errorNext(new RuntimeException("aggregate rejected"))).isTrue();
                    } else {
                        assertThat(completeNext()).isTrue();
                    }
                }
            }
        };
        add(FIRST, 0, 1, 1);
        add(FIRST, 1, 2, 65);
        add(SECOND, 0, 3, 1);
        var pipeline = pipeline(producer);
        assertThatThrownBy(pipeline::pollOnce).hasRootCauseMessage("aggregate rejected");
        assertThat(consumer.committed(Set.of(FIRST, SECOND))).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void dropsOnlyDepartingPartitionsAndResetsTheirWatermarks(boolean lost) throws Exception {
        var producer = new MockProducer<byte[], byte[]>(true, null, new ByteArraySerializer(), new ByteArraySerializer());
        var pipeline = pipeline(producer);
        add(FIRST, 0, 1, 65);
        add(SECOND, 0, 2, 1);
        pipeline.pollOnce();
        if (lost) {
            pipeline.onPartitionsLost(List.of(FIRST));
        } else {
            pipeline.onPartitionsRevoked(List.of(FIRST));
        }
        assertThat(producer.history()).hasSize(2);
        pipeline.onPartitionsAssigned(List.of(FIRST));
        add(FIRST, 1, 3, 1);
        add(FIRST, 2, 4, 126);
        add(SECOND, 1, 5, 126);
        pipeline.pollOnce();
        var aggregates = producer.history().stream().filter(r -> r.topic().equals(config.aggregatesTopic()))
                .map(r -> codec.decodeUsageAggregate(r.value())).toList();
        assertThat(aggregates).extracting(a -> a.msisdn())
                .containsExactlyInAnyOrder(ReferenceData.msisdnOf(1), ReferenceData.msisdnOf(2));
        assertThat(aggregates).allMatch(a -> a.windowStart() == 0 && a.eventCount() == 1);
    }
}
