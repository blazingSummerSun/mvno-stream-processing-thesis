package com.example.mvno.baseline;

import com.example.mvno.common.codec.EventCodec;
import com.example.mvno.common.model.DeadLetter;
import com.example.mvno.common.model.RatedEvent;
import com.example.mvno.common.process.EventProcessor;
import com.example.mvno.common.process.ProcessingResult;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;

/**
 * The baseline: the simplest possible pipeline, as a lower bound of the latency that broker, clients and the test setup
 * add by themselves. One platform thread; per poll batch: {@link EventProcessor} for every record, send rated events
 * and dead letters, wait until all are acknowledged ({@code flush}), then commit the offsets (at-least-once). No windows.
 *
 * <p>Output records keep the input key and timestamp (as Kafka Streams does). A failed send stops the pipeline
 * without committing; after a restart the batch is processed again.
 */
public final class BaselinePipeline implements Runnable {

    private static final Duration POLL_TIMEOUT = Duration.ofMillis(100);

    private final Consumer<byte[], byte[]> consumer;
    private final Producer<byte[], byte[]> producer;
    private final EventProcessor processor;
    private final EventCodec codec;
    private final BaselineConfig config;
    private final Counter recordsIn;
    private final Counter ratedOut;
    private final Counter deadLettersOut;
    private final Timer batchTime;
    private volatile boolean stopped;

    public BaselinePipeline(Consumer<byte[], byte[]> consumer, Producer<byte[], byte[]> producer,
                            EventProcessor processor, EventCodec codec, BaselineConfig config, MeterRegistry registry) {
        this.consumer = consumer;
        this.producer = producer;
        this.processor = processor;
        this.codec = codec;
        this.config = config;
        this.recordsIn = Counter.builder("pipeline.records.in").register(registry);
        this.ratedOut = Counter.builder("pipeline.rated.out").register(registry);
        this.deadLettersOut = Counter.builder("pipeline.dead.letters.out").register(registry);
        this.batchTime = Timer.builder("pipeline.batch.time").description("poll batch: process, send, flush, commit")
                .register(registry);
    }

    @Override
    public void run() {
        consumer.subscribe(List.of(config.inputTopic()));
        try {
            while (!stopped) {
                pollOnce();
            }
        } catch (WakeupException e) {
            if (!stopped) {
                throw e;
            }
        }
    }

    /** Processes one poll batch; returns the number of input records. */
    int pollOnce() {
        ConsumerRecords<byte[], byte[]> records = consumer.poll(POLL_TIMEOUT);
        if (records.isEmpty()) {
            return 0;
        }
        long start = System.nanoTime();
        AtomicReference<Exception> failure = new AtomicReference<>();
        Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
        for (ConsumerRecord<byte[], byte[]> in : records) {
            ProducerRecord<byte[], byte[]> out = switch (processor.process(in.value())) {
                case ProcessingResult.Rated(RatedEvent event) -> {
                    ratedOut.increment();
                    yield new ProducerRecord<>(config.ratedTopic(), null, in.timestamp(), in.key(),
                            codec.encode(event));
                }
                case ProcessingResult.Rejected(DeadLetter deadLetter) -> {
                    deadLettersOut.increment();
                    yield new ProducerRecord<>(config.deadLetterTopic(), null, in.timestamp(), in.key(),
                            codec.encode(deadLetter));
                }
            };
            producer.send(out, (metadata, e) -> {
                if (e != null) {
                    failure.compareAndSet(null, e);
                }
            });
            offsets.put(new TopicPartition(in.topic(), in.partition()), new OffsetAndMetadata(in.offset() + 1));
        }
        producer.flush();
        if (failure.get() != null) {
            throw new IllegalStateException("send failed, offsets not committed", failure.get());
        }
        consumer.commitSync(offsets);
        recordsIn.increment(records.count());
        batchTime.record(Duration.ofNanos(System.nanoTime() - start));
        return records.count();
    }

    /** Called from another thread (shutdown hook): ends {@link #run()} after the current batch. */
    public void stop() {
        stopped = true;
        consumer.wakeup();
    }
}
