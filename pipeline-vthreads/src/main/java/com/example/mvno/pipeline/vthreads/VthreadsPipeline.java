package com.example.mvno.pipeline.vthreads;

import com.example.mvno.common.codec.EventCodec;
import com.example.mvno.common.metrics.MetricNames;
import com.example.mvno.common.model.DeadLetter;
import com.example.mvno.common.model.RatedEvent;
import com.example.mvno.common.process.EventProcessor;
import com.example.mvno.common.process.ProcessingResult;
import com.example.mvno.common.window.WindowConfig;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.StructuredTaskScope;
import java.util.concurrent.StructuredTaskScope.Joiner;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;

final class VthreadsPipeline implements ConsumerRebalanceListener {
    private final Consumer<byte[], byte[]> consumer;
    private final Producer<byte[], byte[]> producer;
    private final EventProcessor processor;
    private final EventCodec codec;
    private final WindowConfig window;
    private final VthreadsConfig config;
    private final Map<TopicPartition, PartitionWindowState> states = new HashMap<>();
    private final Counter recordsIn;
    private final Counter ratedOut;
    private final Counter deadLettersOut;
    private final Counter aggregatesOut;
    private final Counter lateDropped;
    private final Timer batchTime;
    private volatile boolean stopped;

    VthreadsPipeline(Consumer<byte[], byte[]> consumer, Producer<byte[], byte[]> producer,
                     EventProcessor processor, EventCodec codec, WindowConfig window,
                     VthreadsConfig config, MeterRegistry registry) {
        this.consumer = consumer;
        this.producer = producer;
        this.processor = processor;
        this.codec = codec;
        this.window = window;
        this.config = config;
        recordsIn = registry.counter("pipeline.records.in");
        ratedOut = registry.counter("pipeline.rated.out");
        deadLettersOut = registry.counter("pipeline.dead.letters.out");
        aggregatesOut = registry.counter("pipeline.aggregates.out");
        lateDropped = registry.counter(MetricNames.LATE_EVENTS_DROPPED);
        batchTime = registry.timer("pipeline.batch.time");
    }

    void run() throws InterruptedException {
        consumer.subscribe(List.of(config.inputTopic()), this);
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

    void stop() {
        stopped = true;
        consumer.wakeup();
    }

    @Override
    public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
        // State is allocated lazily on the first record of a new assignment.
    }

    @Override
    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
        partitions.forEach(states::remove);
    }

    @Override
    public void onPartitionsLost(Collection<TopicPartition> partitions) {
        partitions.forEach(states::remove);
    }

    void pollOnce() throws InterruptedException {
        var records = consumer.poll(Duration.ofMillis(100));
        if (records.isEmpty()) {
            return;
        }
        long start = System.nanoTime();
        AtomicReference<Exception> failure = new AtomicReference<>();
        Callback callback = (metadata, error) -> {
            if (error != null) {
                failure.compareAndSet(null, error);
            }
        };
        try (var scope = StructuredTaskScope.open(Joiner.awaitAllSuccessfulOrThrow())) {
            for (TopicPartition partition : records.partitions()) {
                var state = states.computeIfAbsent(partition, ignored -> new PartitionWindowState(window));
                var batch = records.records(partition);
                scope.fork(() -> {
                    for (var record : batch) {
                        if (Thread.currentThread().isInterrupted()) {
                            throw new InterruptedException();
                        }
                        process(record, state, callback);
                    }
                    return null;
                });
            }
            scope.join();
        }
        // One barrier for all partitions, including potentially many aggregates per input record.
        producer.flush();
        if (failure.get() != null) {
            throw new IllegalStateException("Send failed, offsets not committed", failure.get());
        }
        consumer.commitSync(records.nextOffsets());
        recordsIn.increment(records.count());
        batchTime.record(Duration.ofNanos(System.nanoTime() - start));
    }

    private void process(ConsumerRecord<byte[], byte[]> in, PartitionWindowState state, Callback callback) {
        switch (processor.process(in.value())) {
            case ProcessingResult.Rejected(DeadLetter rejected) -> {
                producer.send(new ProducerRecord<>(config.deadLetterTopic(), null, in.timestamp(), in.key(),
                        codec.encode(rejected)), callback);
                deadLettersOut.increment();
            }
            case ProcessingResult.Rated(RatedEvent event) -> {
                producer.send(new ProducerRecord<>(config.ratedTopic(), null, in.timestamp(), in.key(),
                        codec.encode(event)), callback);
                ratedOut.increment();
                boolean accepted = state.add(event, aggregate -> {
                    byte[] key = aggregate.msisdn().getBytes(StandardCharsets.UTF_8);
                    producer.send(new ProducerRecord<>(config.aggregatesTopic(), key, codec.encode(aggregate)), callback);
                    aggregatesOut.increment();
                });
                if (!accepted) {
                    lateDropped.increment();
                }
            }
        }
    }
}
