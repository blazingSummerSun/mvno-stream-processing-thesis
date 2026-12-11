package com.example.mvno.generator;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.mvno.common.codec.EventCodec;
import com.example.mvno.common.model.ControlEvents;
import com.example.mvno.common.model.RatedEvent;
import com.example.mvno.common.model.TrafficEvent;
import com.example.mvno.common.process.EventProcessor;
import com.example.mvno.common.process.ProcessingResult;
import com.example.mvno.common.reference.ReferenceData;
import com.example.mvno.generator.expected.ExpectedReport;
import com.example.mvno.generator.metrics.MetricsServer;
import com.example.mvno.generator.scenario.Scenario;
import com.example.mvno.generator.schedule.KafkaEventSink;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

/** End to end against a real broker (same image as infra/docker-compose.yml). */
@Testcontainers
class GeneratorIT {

    private static final String TOPIC = "cdr-events";
    private static final int PARTITIONS = 12;

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.4.0");

    @TempDir
    Path dir;

    @Test
    void sendsScenarioToKafkaWithKeysTimestampsFlushEventsAndMatchingExpectedTotals() throws Exception {
        String bootstrap = KAFKA.getBootstrapServers();
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap))) {
            admin.createTopics(List.of(new NewTopic(TOPIC, PARTITIONS, (short) 1))).all().get();
        }
        Scenario scenario = TestScenarios.constant(2000, "PT3S", 0.02);
        GeneratorConfig config = new GeneratorConfig(Path.of("test.yaml"), bootstrap, TOPIC, 0, dir, 1.0,
                Duration.ofNanos(100_000), Duration.ofSeconds(1), "kafka");
        Map<String, Object> producerConfig = KafkaEventSink.effectiveConfig(bootstrap, scenario.producer());

        PrometheusMeterRegistry registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        ExpectedReport report;
        String metrics;
        try (MetricsServer server = new MetricsServer(0, registry)) {
            report = new Generator(scenario, config, PARTITIONS, producerConfig)
                    .run(registry, m -> new KafkaEventSink(producerConfig, TOPIC, m));
            metrics = HttpClient.newHttpClient().send(
                    HttpRequest.newBuilder(URI.create("http://localhost:" + server.port() + "/metrics")).build(),
                    HttpResponse.BodyHandlers.ofString()).body();
        }
        assertThat(report.valid()).as(report.invalidReasons().toString()).isTrue();
        assertThat(report.eventsAcked()).isEqualTo(report.eventsPlanned() + PARTITIONS);
        assertThat(metrics).contains("generator_send_lag_seconds_count", "generator_events_sent_total",
                "generator_target_rate", "generator_producer_errors_total");

        List<ConsumerRecord<byte[], byte[]>> records = consumeAll(bootstrap, report.eventsAcked());
        assertThat(records).hasSize((int) report.eventsAcked());

        EventCodec codec = new EventCodec();
        EventProcessor processor = new EventProcessor(codec, ReferenceData.generate(scenario.referenceDataConfig()));
        Set<Integer> flushPartitions = new HashSet<>();
        Set<Long> ids = new HashSet<>();
        long valid = 0;
        long cost = 0;
        for (ConsumerRecord<byte[], byte[]> r : records) {
            String key = new String(r.key(), StandardCharsets.US_ASCII);
            switch (processor.process(r.value())) {
                case ProcessingResult.Rated(RatedEvent e) -> {
                    assertThat(ids.add(e.eventId())).isTrue();
                    assertThat(key).isEqualTo(e.msisdn());
                    assertThat(r.timestamp()).isEqualTo(e.eventTime() / 1_000);
                    if (ControlEvents.isFlush(e.msisdn())) {
                        flushPartitions.add(r.partition());
                        assertThat(e.eventId()).isGreaterThan(report.lastEventId());
                    } else {
                        valid++;
                        cost += e.costMicros();
                    }
                }
                case ProcessingResult.Rejected rejected -> {
                    if (rejected.deadLetter().eventId() != 0) {
                        assertThat(ids.add(rejected.deadLetter().eventId())).isTrue();
                    }
                }
            }
        }
        assertThat(flushPartitions).hasSize(PARTITIONS);
        assertThat(valid).isEqualTo(report.validEvents());
        assertThat(cost).isEqualTo(report.totalCostMicros());

        // the flush event of each partition comes after all traffic of that partition
        Map<Integer, Long> maxTrafficOffset = new HashMap<>();
        Map<Integer, Long> flushOffset = new HashMap<>();
        for (ConsumerRecord<byte[], byte[]> r : records) {
            TrafficEvent e = tryDecode(codec, r.value());
            if (e != null && ControlEvents.isFlush(e.msisdn())) {
                flushOffset.put(r.partition(), r.offset());
            } else {
                maxTrafficOffset.merge(r.partition(), r.offset(), Math::max);
            }
        }
        maxTrafficOffset.forEach((p, o) -> assertThat(flushOffset.get(p)).isGreaterThan(o));
    }

    private static TrafficEvent tryDecode(EventCodec codec, byte[] value) {
        try {
            return codec.decodeTrafficEvent(value);
        } catch (RuntimeException e) {
            return null;
        }
    }

    private static List<ConsumerRecord<byte[], byte[]>> consumeAll(String bootstrap, long expected) {
        Map<String, Object> props = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName(),
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        List<ConsumerRecord<byte[], byte[]>> records = new ArrayList<>();
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(props)) {
            List<TopicPartition> partitions = new ArrayList<>();
            for (int p = 0; p < PARTITIONS; p++) {
                partitions.add(new TopicPartition(TOPIC, p));
            }
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (records.size() < expected && System.nanoTime() < deadline) {
                consumer.poll(Duration.ofMillis(200)).forEach(records::add);
            }
            // nothing beyond the expected records
            consumer.poll(Duration.ofMillis(500)).forEach(records::add);
        }
        return records;
    }
}
