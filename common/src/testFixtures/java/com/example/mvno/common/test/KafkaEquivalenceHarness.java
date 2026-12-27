package com.example.mvno.common.test;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.mvno.common.codec.EventCodec;
import com.example.mvno.common.model.DeadLetter;
import com.example.mvno.common.model.EventType;
import com.example.mvno.common.model.RatedEvent;
import com.example.mvno.common.model.RejectReason;
import com.example.mvno.common.model.TrafficEvent;
import com.example.mvno.common.model.UsageAggregate;
import com.example.mvno.common.reference.ReferenceData;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.testcontainers.kafka.KafkaContainer;
import tools.jackson.databind.json.JsonMapper;

/** Run the same failure-free input and assertions with each module's own pipeline launcher. */
public final class KafkaEquivalenceHarness {
    private static final long T0 = 1_767_225_600_000_000L;
    private static final String A = "999000000002";
    private static final String B = "999000000001";
    private static final String FLUSH = "999000000000";
    private static final String GROUP = "equivalence";
    private static final String INPUT = "cdr-events";
    private static final String RATED = "rated-events";
    private static final String AGGREGATES = "usage-aggregates";
    private static final String DEAD = "dead-letter";
    private final EventCodec codec = new EventCodec();

    @FunctionalInterface
    public interface Launcher {
        AutoCloseable start(String bootstrap, String group, Path scenario) throws Exception;
    }

    private record Input(int partition, long id, int subscriber, long timeMs, EventType type,
                         int seconds, long bytes, int sms, String cell, String raw) {
        byte[] payload(EventCodec codec) {
            if (raw != null) {
                return raw.getBytes(StandardCharsets.UTF_8);
            }
            long time = T0 + timeMs * 1000;
            return codec.encode(new TrafficEvent(id, type, ReferenceData.msisdnOf(subscriber),
                    ReferenceData.imsiOf(subscriber), cell == null ? "cell" : cell, time, time,
                    seconds, bytes, sms, ""));
        }
    }

    public void verify(Path directory, Launcher launcher) throws Exception {
        Path scenario = directory.resolve("scenario.yaml");
        try (var source = getClass().getResourceAsStream("/equivalence/scenario.yaml")) {
            Files.copy(Objects.requireNonNull(source), scenario);
        }
        Input[] input;
        try (var source = getClass().getResourceAsStream("/equivalence/input.json")) {
            input = JsonMapper.builder().build().readValue(Objects.requireNonNull(source), Input[].class);
        }
        try (var kafka = new KafkaContainer("apache/kafka:4.4.0")) {
            kafka.start();
            String bootstrap = kafka.getBootstrapServers();
            try (Admin admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
                var append = Map.of("message.timestamp.type", "LogAppendTime");
                admin.createTopics(List.of(new NewTopic(INPUT, 2, (short) 1),
                        new NewTopic(RATED, 2, (short) 1).configs(append),
                        new NewTopic(AGGREGATES, 2, (short) 1).configs(append),
                        new NewTopic(DEAD, 1, (short) 1).configs(append))).all().get(30, TimeUnit.SECONDS);
            }
            try (var reader = new KafkaConsumer<>(Map.of("bootstrap.servers", bootstrap, "group.id", GROUP,
                    "enable.auto.commit", false, "isolation.level", "read_committed"),
                    new ByteArrayDeserializer(), new ByteArrayDeserializer());
                 var writer = new KafkaProducer<>(Map.of("bootstrap.servers", bootstrap),
                         new ByteArraySerializer(), new ByteArraySerializer());
                 var _ = launcher.start(bootstrap, GROUP, scenario)) {
                Map<TopicPartition, Long> inputEnds = new HashMap<>();
                for (Input row : input) {
                    // Advance P0 past its first window before P1 sees any traffic.
                    if (row.id == 6) {
                        awaitCommits(reader, inputEnds);
                    }
                    byte[] key = ReferenceData.msisdnOf(row.subscriber).getBytes(StandardCharsets.UTF_8);
                    var sent = writer.send(new ProducerRecord<>(INPUT, row.partition, T0 / 1000 + row.timeMs,
                            key, row.payload(codec))).get(10, TimeUnit.SECONDS);
                    inputEnds.put(new TopicPartition(INPUT, sent.partition()), sent.offset() + 1);
                }
                awaitCommits(reader, inputEnds);
                checkOutputs(reader, input);
            }
        }
    }

    // The reader uses manual assignment only. It never joins the pipeline group or writes offsets.
    private static void awaitCommits(KafkaConsumer<byte[], byte[]> reader, Map<TopicPartition, Long> ends)
            throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        Map<TopicPartition, OffsetAndMetadata> committed;
        do {
            committed = reader.committed(ends.keySet(), Duration.ofSeconds(10));
            boolean complete = true;
            for (var entry : ends.entrySet()) {
                var offset = committed.get(entry.getKey());
                if (offset == null || offset.offset() < entry.getValue()) {
                    complete = false;
                    break;
                }
            }
            if (complete) {
                return;
            }
            Thread.sleep(50);
        } while (System.nanoTime() < deadline);
        throw new AssertionError("Expected input offsets " + ends + ", committed " + committed);
    }

    private void checkOutputs(KafkaConsumer<byte[], byte[]> reader, Input[] input) {
        var outputs = List.of(new TopicPartition(RATED, 0), new TopicPartition(RATED, 1),
                new TopicPartition(AGGREGATES, 0), new TopicPartition(AGGREGATES, 1), new TopicPartition(DEAD, 0));
        reader.assign(outputs);
        var ends = reader.endOffsets(outputs);
        reader.seekToBeginning(outputs);
        List<RatedEvent> rated = new ArrayList<>();
        List<UsageAggregate> aggregates = new ArrayList<>();
        List<DeadLetter> dead = new ArrayList<>();
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (outputs.stream().anyMatch(tp -> reader.position(tp) < ends.get(tp))) {
            if (System.nanoTime() >= deadline) {
                throw new AssertionError("Timed out reading outputs to " + ends);
            }
            for (var record : reader.poll(Duration.ofMillis(200))) {
                if (record.offset() >= ends.get(new TopicPartition(record.topic(), record.partition()))) {
                    continue;
                }
                switch (record.topic()) {
                    case RATED -> rated.add(codec.decodeRatedEvent(record.value()));
                    case AGGREGATES -> aggregates.add(codec.decodeUsageAggregate(record.value()));
                    case DEAD -> dead.add(codec.decodeDeadLetter(record.value()));
                    default -> throw new AssertionError(record.topic());
                }
            }
        }
        assertThat(rated).containsExactlyInAnyOrder(
                sms(1, A, 1_000_000, 1, 73_364),
                new RatedEvent(2, EventType.DATA, A, T0 + 60_000_000, T0 + 60_000_000, 0, 1_048_577, 0, 0, 36_596),
                new RatedEvent(3, EventType.VOICE, A, T0 + 59_999_000, T0 + 59_999_000, 60, 0, 0, 0, 118_528),
                sms(4, A, 65_000_000, 2, 146_728),
                sms(5, A, 59_998_000, 3, 220_092),
                new RatedEvent(6, EventType.DATA, B, T0 + 2_000_000, T0 + 2_000_000, 0, 1, 0, 0, 18_298),
                sms(8, B, 3_000_000, 1, 73_364),
                sms(9, FLUSH, 126_000_000, 1, 73_364),
                sms(10, FLUSH, 126_000_000, 1, 73_364));
        assertThat(dead).containsExactlyInAnyOrder(
                DeadLetter.of(0, RejectReason.MALFORMED_PAYLOAD, "Payload is JSON null", input[2].payload(codec)),
                DeadLetter.of(7, RejectReason.MISSING_FIELD, "cellId is missing", input[7].payload(codec)));
        assertThat(aggregates).containsExactlyInAnyOrder(
                new UsageAggregate(A, T0, T0 + 60_000_000, 2, 60, 0, 1, 191_892),
                new UsageAggregate(A, T0 + 60_000_000, T0 + 120_000_000, 2, 0, 1_048_577, 2, 183_324),
                new UsageAggregate(B, T0, T0 + 60_000_000, 2, 0, 1, 1, 91_662));
    }

    private static RatedEvent sms(long id, String number, long offset, int count, long cost) {
        return new RatedEvent(id, EventType.SMS, number, T0 + offset, T0 + offset, 0, 0, count, 0, cost);
    }
}
