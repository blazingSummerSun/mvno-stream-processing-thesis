package com.example.mvno.pipeline.vthreads;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.mvno.common.metrics.MetricNames;
import com.example.mvno.common.test.KafkaEquivalenceHarness;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class VthreadsEquivalenceIT {
    @Test
    void matchesFixedOutputsAcrossMultiplePolls(@TempDir Path temp) throws Exception {
        var registry = new SimpleMeterRegistry();
        try {
            new KafkaEquivalenceHarness().verify(temp, (bootstrap, group, file) -> {
                var config = VthreadsConfig.fromEnv(Map.of("KAFKA_BOOTSTRAP_SERVERS", bootstrap,
                        "PIPELINE_SCENARIO", file.toString(), "PIPELINE_GROUP_ID", group,
                        "PIPELINE_MAX_POLL_RECORDS", "2"));
                var consumer = new KafkaConsumer<byte[], byte[]>(VirtualThreadsPipelineMain.consumerConfig(config));
                var producer = new KafkaProducer<byte[], byte[]>(VirtualThreadsPipelineMain.producerConfig(config));
                var pipeline = VirtualThreadsPipelineMain.create(config, consumer, producer, registry);
                var run = new FutureTask<Void>(() -> {
                    try (consumer; producer) {
                        pipeline.run();
                    }
                    return null;
                });
                Thread.ofPlatform().name("vthreads-poll").start(run);
                return () -> {
                    pipeline.stop();
                    run.get(20, TimeUnit.SECONDS);
                };
            });
            assertThat(registry.get(MetricNames.LATE_EVENTS_DROPPED).counter().count()).isEqualTo(1);
        } finally {
            registry.close();
        }
    }
}
