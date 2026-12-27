package com.example.mvno.collector;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.mvno.baseline.BaselineConfig;
import com.example.mvno.baseline.BaselineMain;
import com.example.mvno.baseline.BaselinePipeline;
import com.example.mvno.common.codec.EventCodec;
import com.example.mvno.common.model.ControlEvents;
import com.example.mvno.common.model.EventType;
import com.example.mvno.common.model.RatedEvent;
import com.example.mvno.common.model.RejectReason;
import com.example.mvno.common.model.UsageAggregate;
import com.example.mvno.common.reference.ReferenceData;
import com.example.mvno.common.run.ExpectedReport;
import com.example.mvno.common.run.LagSummary;
import com.example.mvno.common.run.RunFiles;
import com.example.mvno.common.run.RunPlan;
import com.example.mvno.common.run.TypeTotals;
import com.example.mvno.generator.Generator;
import com.example.mvno.generator.GeneratorConfig;
import com.example.mvno.generator.scenario.Scenario;
import com.example.mvno.generator.scenario.ScenarioLoader;
import com.example.mvno.generator.schedule.KafkaEventSink;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.roaringbitmap.longlong.Roaring64Bitmap;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import tools.jackson.databind.JsonNode;

/**
 * generator -> pipeline-baseline -> collector against a real broker (same image as infra/docker-compose.yml), all three
 * in this JVM, on a short scenario with bursts. Topics as created by scripts/create-topics.sh.
 */
@Testcontainers
class EndToEndIT {

    private static final String SCENARIO = """
            name: e2e
            seed: 5
            duration: PT6S
            warmUp: PT1S
            rate:
              profile: { type: constant, rate: 1500 }
              mmpp:
                levels:
                  - { name: normal, multiplier: 1.0 }
                  - { name: burst,  multiplier: 3.0 }
                transitionRates:
                  normal: { burst: 0.5 }
                  burst:  { normal: 1.0 }
            eventMix: { VOICE: 0.3, SMS: 0.4, DATA: 0.3 }
            messageSize:
              VOICE: { type: fixed, size: 512 }
              SMS:   { type: uniform, min: 400, max: 640 }
              DATA:  { type: lognormal, median: 600, sigma: 0.3, min: 400, max: 2048 }
            invalid: { share: 0.02 }
            subscribers: { count: 10000, zipfExponent: 0.6 }
            referenceData: { seed: 7, tariffPlanCount: 20 }
            window: { size: PT60S, allowedLateness: PT5S }
            """;

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.4.0");

    @TempDir
    Path tmp;

    @Test
    void nothingLostOrDuplicatedAndSummaryIsComplete() throws Exception {
        String bootstrap = KAFKA.getBootstrapServers();
        createTopics(bootstrap);
        Path scenarioFile = tmp.resolve("e2e.yaml");
        Files.writeString(scenarioFile, SCENARIO);
        Path runDir = tmp.resolve("results/e2e/baseline/r1");

        // pipeline
        BaselineConfig baselineConfig = new BaselineConfig(bootstrap, scenarioFile, "pipeline-baseline",
                "cdr-events", "rated-events", "dead-letter", 0);
        KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(BaselineMain.consumerConfig(baselineConfig));
        KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(BaselineMain.producerConfig(baselineConfig));
        BaselinePipeline pipeline = BaselineMain.create(baselineConfig, consumer, producer, new SimpleMeterRegistry());
        Thread pipelineThread = Thread.ofPlatform().name("baseline").start(pipeline);

        // collector (waits for run-plan.json)
        CollectorConfig collectorConfig = CollectorConfig.fromEnv(Map.of(
                "KAFKA_BOOTSTRAP_SERVERS", bootstrap,
                "COLLECTOR_RUN_DIR", runDir.toString(),
                "COLLECTOR_METRICS_PORT", "0",
                "COLLECTOR_QUIET_PERIOD", "PT3S",
                "COLLECTOR_IDLE_TIMEOUT", "PT60S",
                "COLLECTOR_TIMEOUT", "PT3M",
                "COLLECTOR_EXPECTED_WAIT", "PT30S",
                "COLLECTOR_EXPECT_AGGREGATES", "false",
                "GIT_COMMIT", "test"));
        CompletableFuture<Summary> collector = CompletableFuture.supplyAsync(() -> {
            try {
                return new Collector(collectorConfig, new SimpleMeterRegistry()).run();
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
        });

        // generator
        Scenario scenario = new ScenarioLoader().load(scenarioFile);
        GeneratorConfig generatorConfig = new GeneratorConfig(scenarioFile, bootstrap, "cdr-events", 0, runDir, 1.0,
                Duration.ofNanos(100_000), Duration.ofSeconds(1), "kafka");
        Map<String, Object> producerConfig = KafkaEventSink.effectiveConfig(bootstrap, scenario.producer());
        ExpectedReport report = new Generator(scenario, generatorConfig, 12, producerConfig)
                .run(new SimpleMeterRegistry(), m -> new KafkaEventSink(producerConfig, "cdr-events", m));
        report.write(runDir.resolve(RunFiles.EXPECTED));

        Summary summary = collector.get(3, TimeUnit.MINUTES);
        pipeline.stop();
        pipelineThread.join(10_000);
        consumer.close();
        producer.close();

        assertThat(summary.endState()).isEqualTo("DONE");
        assertThat(summary.measurementRun()).isTrue();
        assertThat(summary.events().expectedValid()).isEqualTo(report.validEvents()).isPositive();
        assertThat(summary.events().lost()).isZero();
        assertThat(summary.events().duplicates()).isZero();
        assertThat(summary.events().unexpected()).isZero();
        assertThat(summary.events().flushEventsReceived()).isEqualTo(12);
        assertThat(summary.events().deadLettersMatch()).isTrue();
        assertThat(summary.events().ratingMatches()).isTrue();
        assertThat(summary.aggregates().status()).isEqualTo(AggregateCheck.Status.NOT_APPLICABLE);
        assertThat(summary.retention().ok()).isTrue();
        assertThat(summary.undecodableRecords()).isEmpty();
        assertThat(summary.latency().count()).isPositive();
        assertThat(summary.latency().negativeCount()).isZero();
        assertThat(summary.latency().p50Micros()).isPositive().isLessThanOrEqualTo(summary.latency().p99Micros());
        assertThat(summary.collector().samples()).isPositive();
        assertThat(summary.recovery()).isNotNull();
        // the generator's own validity (send lag) depends on the test machine; everything else must hold
        if (report.valid()) {
            assertThat(summary.valid()).as(summary.invalidReasons().toString()).isTrue();
        }

        // files
        assertThat(runDir.resolve(ResultWriter.LATENCY_LOG)).isNotEmptyFile();
        List<String> csv = Files.readAllLines(runDir.resolve(ResultWriter.TIMESERIES));
        assertThat(csv.size() - 1).isGreaterThanOrEqualTo(6);
        JsonNode json = RunFiles.readJson(runDir.resolve(ResultWriter.SUMMARY), JsonNode.class);
        for (var component : Summary.class.getRecordComponents()) {
            assertThat(json.has(component.getName())).as(component.getName()).isTrue();
            if (!component.getName().equals("environment")) { // written by the run script, absent here
                assertThat(json.get(component.getName()).isNull()).as(component.getName()).isFalse();
            }
        }
        assertThat(json.get("files").get("expected").asString()).isEqualTo(RunFiles.EXPECTED);
        assertThat(json.get("collectorRuntime").get("jdk").asString()).isNotBlank();
    }

    private static void createTopics(String bootstrap) throws Exception {
        createTopics(bootstrap, "");
    }

    @Test
    void receivesFinalAggregateAfterSeeingEveryRatedFlush() throws Exception {
        String bootstrap = KAFKA.getBootstrapServers();
        String prefix = "drain-";
        createTopics(bootstrap, prefix);
        Path runDir = tmp.resolve("results/e2e/vthreads/drain");
        long startNanos = System.nanoTime();
        long startMicros = System.currentTimeMillis() * 1_000;
        long endMicros = startMicros + 1_000_000;
        new RunPlan("drain", 1, 1, Map.of(), prefix + "cdr-events", 12, startMicros, startNanos,
                endMicros, endMicros, List.of()).write(runDir.resolve(RunFiles.RUN_PLAN));
        long windowStart = Math.floorDiv(startMicros, 60_000_000) * 60_000_000;
        String msisdn = ReferenceData.msisdnOf(1);
        var rated = new RatedEvent(1, EventType.SMS, msisdn, startMicros, startMicros, 0, 0, 1, 1, 10);
        var aggregate = new UsageAggregate(msisdn, windowStart, windowStart + 60_000_000, 1, 0, 0, 1, 10);

        var rejects = new EnumMap<RejectReason, Long>(RejectReason.class);
        for (var reason : RejectReason.values()) {
            rejects.put(reason, 0L);
        }
        new ExpectedReport("drain", 1, 1, Map.of(), prefix + "cdr-events", 12, startMicros, endMicros, endMicros,
                1, 1, 1, 13, 13, 0, 1, rejects, Map.of(EventType.SMS, TypeTotals.ZERO.plus(rated)), 10,
                ExpectedReport.PartitionLoad.of(new long[12]), new ExpectedReport.Flush(ControlEvents.FLUSH_MSISDN,
                2, 12, endMicros), LagSummary.EMPTY, LagSummary.EMPTY, Map.of(), true, List.of())
                .write(runDir.resolve(RunFiles.EXPECTED));
        RunFiles.writeValidIds(runDir.resolve(RunFiles.VALID_IDS), Roaring64Bitmap.bitmapOf(1));

        var config = CollectorConfig.fromEnv(Map.of(
                "KAFKA_BOOTSTRAP_SERVERS", bootstrap,
                "COLLECTOR_RUN_DIR", runDir.toString(),
                "COLLECTOR_INPUT_TOPIC", prefix + "cdr-events",
                "COLLECTOR_RATED_TOPIC", prefix + "rated-events",
                "COLLECTOR_AGGREGATES_TOPIC", prefix + "usage-aggregates",
                "COLLECTOR_DEAD_LETTER_TOPIC", prefix + "dead-letter",
                "COLLECTOR_QUIET_PERIOD", "PT4S",
                "COLLECTOR_TIMEOUT", "PT20S"));
        var registry = new SimpleMeterRegistry();
        var app = new Collector(config, registry);
        var result = new CompletableFuture<Summary>();
        Thread collector = Thread.ofPlatform().start(() -> {
            try {
                result.complete(app.run());
            } catch (Exception e) {
                result.completeExceptionally(e);
            }
        });
        var codec = new EventCodec();
        try (var producer = new KafkaProducer<>(Map.of("bootstrap.servers", bootstrap),
                new ByteArraySerializer(), new ByteArraySerializer())) {
            producer.send(new ProducerRecord<>(config.ratedTopic(), codec.encode(rated))).get(5, TimeUnit.SECONDS);
            for (int partition = 0; partition < 12; partition++) {
                producer.send(new ProducerRecord<>(config.ratedTopic(), partition, null,
                        codec.encode(TestData.flush(partition + 2)))).get(5, TimeUnit.SECONDS);
            }
            // Wait for the live combined gauge before producing the late aggregate.
            var flushSeen = registry.get("collector.flush.events.seen").gauge();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (flushSeen.value() < 12 && !result.isDone() && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            assertThat(flushSeen.value()).isEqualTo(12);
            assertThat(result).isNotDone();
            producer.send(new ProducerRecord<>(config.aggregatesTopic(), codec.encode(aggregate)))
                    .get(5, TimeUnit.SECONDS);
            Summary summary = result.get(15, TimeUnit.SECONDS);
            assertThat(summary.endState()).isEqualTo("DONE");
            assertThat(summary.valid()).as("%s%n%s", summary.invalidReasons(),
                    Files.readString(runDir.resolve(ResultWriter.TIMESERIES))).isTrue();
            assertThat(summary.events().flushEventsReceived()).isEqualTo(12);
            assertThat(summary.aggregates().records()).isEqualTo(1);
            assertThat(summary.aggregates().status()).isEqualTo(AggregateCheck.Status.MATCH);
        } finally {
            collector.interrupt();
            collector.join(10_000);
            registry.close();
        }
    }

    private static void createTopics(String bootstrap, String prefix) throws Exception {
        Map<String, String> appendTime = Map.of("message.timestamp.type", "LogAppendTime");
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap))) {
            admin.createTopics(List.of(
                    new NewTopic(prefix + "cdr-events", 12, (short) 1),
                    new NewTopic(prefix + "rated-events", 12, (short) 1).configs(appendTime),
                    new NewTopic(prefix + "usage-aggregates", 12, (short) 1).configs(appendTime),
                    new NewTopic(prefix + "dead-letter", 1, (short) 1).configs(appendTime))).all().get();
        }
    }
}
