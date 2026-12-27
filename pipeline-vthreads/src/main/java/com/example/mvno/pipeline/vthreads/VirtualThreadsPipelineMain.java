package com.example.mvno.pipeline.vthreads;

import com.example.mvno.common.codec.EventCodec;
import com.example.mvno.common.config.ProcessingConfig;
import com.example.mvno.common.metrics.MetricsServer;
import com.example.mvno.common.process.EventProcessor;
import com.example.mvno.common.reference.ReferenceData;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.jvm.JvmGcMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmMemoryMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmThreadMetrics;
import io.micrometer.core.instrument.binder.system.ProcessorMetrics;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import java.lang.management.ManagementFactory;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Entry point of the virtual threads pipeline. Configuration: {@link VthreadsConfig}. */
public final class VirtualThreadsPipelineMain {

    private static final Logger LOG = LoggerFactory.getLogger(VirtualThreadsPipelineMain.class);

    private VirtualThreadsPipelineMain() {
    }

    public static void main(String[] args) throws Exception {
        VthreadsConfig config = VthreadsConfig.fromEnv(System.getenv());
        LOG.info("Vthreads config: {}", config);
        LOG.info("JDK {}, JVM arguments {}", Runtime.version(), ManagementFactory.getRuntimeMXBean().getInputArguments());
        PrometheusMeterRegistry registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        new JvmMemoryMetrics().bindTo(registry);
        new JvmThreadMetrics().bindTo(registry);
        new ProcessorMetrics().bindTo(registry);
        try (JvmGcMetrics gc = new JvmGcMetrics();
             MetricsServer server = new MetricsServer(config.metricsPort(), registry);
             KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(consumerConfig(config));
             KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(producerConfig(config))) {
            gc.bindTo(registry);
            VthreadsPipeline pipeline = create(config, consumer, producer, registry);
            Thread main = Thread.currentThread();
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                pipeline.stop();
                try {
                    main.join(10_000);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }));
            LOG.info("Metrics at http://localhost:{}/metrics; consuming {}", server.port(), config.inputTopic());
            pipeline.run();
        }
        LOG.info("Stopped");
    }

    /** Builds the pipeline with reference data from the scenario file (also used by the end-to-end test). */
    static VthreadsPipeline create(VthreadsConfig config, Consumer<byte[], byte[]> consumer,
                                   Producer<byte[], byte[]> producer,
                                   MeterRegistry registry) {
        ProcessingConfig processing = ProcessingConfig.fromScenario(config.scenarioFile());
        LOG.info("Processing config from {}: {}", config.scenarioFile(), processing);
        EventCodec codec = new EventCodec();
        EventProcessor processor = new EventProcessor(codec, ReferenceData.generate(processing.referenceData()));
        return new VthreadsPipeline(consumer, producer, processor, codec, processing.window(), config, registry);
    }

    static Map<String, Object> consumerConfig(VthreadsConfig config) {
        Map<String, Object> props = new LinkedHashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, config.groupId());
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, config.maxPollRecords());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        LOG.info("Consumer config (all else Kafka client defaults): {}", props);
        return props;
    }

    /** Kafka 4.x client defaults: acks=all, enable.idempotence=true, linger.ms=5; nothing tuned. */
    static Map<String, Object> producerConfig(VthreadsConfig config) {
        Map<String, Object> props = new LinkedHashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        LOG.info("Producer config (all else Kafka client defaults): {}", props);
        return props;
    }
}
