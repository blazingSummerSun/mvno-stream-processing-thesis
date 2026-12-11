package com.example.mvno.generator.schedule;

import com.example.mvno.generator.metrics.GeneratorMetrics;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;

/**
 * Sends planned events with a {@link KafkaProducer}: key = msisdn, value = serialized event, explicit partition,
 * record timestamp = event time (ms). Acknowledgements and errors are counted in {@link GeneratorMetrics}.
 */
public final class KafkaEventSink implements EventSink {

    /**
     * Producer defaults; scenario {@code producer:} entries override them. Idempotence keeps the generator from
     * creating duplicates on retries; the large buffer keeps {@code send()} from blocking during bursts;
     * {@code linger.ms=5} was chosen by measurement and adds to the latency floor of every variant equally (DESIGN.md 4.10).
     */
    public static Map<String, Object> defaultConfig() {
        Map<String, Object> config = new LinkedHashMap<>();
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        config.put(ProducerConfig.LINGER_MS_CONFIG, "5");
        config.put(ProducerConfig.BATCH_SIZE_CONFIG, "131072");
        config.put(ProducerConfig.BUFFER_MEMORY_CONFIG, String.valueOf(256L * 1024 * 1024));
        config.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "none");
        config.put(ProducerConfig.CLIENT_ID_CONFIG, "generator");
        return config;
    }

    /** Defaults + scenario overrides + bootstrap servers and serializers (which cannot be overridden). */
    public static Map<String, Object> effectiveConfig(String bootstrapServers, Map<String, String> overrides) {
        Map<String, Object> config = defaultConfig();
        config.putAll(overrides);
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        return config;
    }

    private final KafkaProducer<byte[], byte[]> producer;
    private final String topic;
    private final GeneratorMetrics metrics;

    public KafkaEventSink(Map<String, Object> config, String topic, GeneratorMetrics metrics) {
        this.producer = new KafkaProducer<>(config);
        this.topic = topic;
        this.metrics = metrics;
        // Load the topic metadata now: otherwise the first send() blocks on it and delays the first events.
        producer.partitionsFor(topic);
    }

    @Override
    public void send(PlannedEvent event) {
        ProducerRecord<byte[], byte[]> record = new ProducerRecord<>(topic, event.partition(), event.timestampMs(),
                event.key(), event.value());
        producer.send(record, (metadata, exception) -> {
            if (exception == null) {
                metrics.acked();
            } else {
                metrics.producerError(exception);
            }
        });
    }

    @Override
    public void flush() {
        producer.flush();
    }

    @Override
    public void close() {
        producer.close();
    }
}
