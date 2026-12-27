package com.example.mvno.collector;

import com.example.mvno.collector.IntervalRow.LagSample;
import com.example.mvno.common.codec.EventCodec;
import com.example.mvno.common.model.DeadLetter;
import com.example.mvno.common.model.RatedEvent;
import com.example.mvno.common.model.UsageAggregate;
import com.example.mvno.common.run.RunPlan;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.HdrHistogram.Histogram;
import org.apache.kafka.clients.consumer.CloseOptions;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** One poll loop and its reader-owned state. Only snapshots and progress cross the thread boundary. */
final class CollectorReader {
    private static final Logger LOG = LoggerFactory.getLogger(CollectorReader.class);
    private static final Duration POLL_TIMEOUT = Duration.ofMillis(100);
    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(2);
    private static final long DRAIN_FRESH_NANOS = TimeUnit.SECONDS.toNanos(1);
    private static final int MAX_POLL_RECORDS = 4_000;
    private static final long NO_CONFIRMATION = Long.MIN_VALUE;

    enum Kind { EVENTS, AGGREGATES }

    record Second(Kind kind, long epochSecond, LagSample lag, long received, long rated, long duplicates,
                  long deadLetters, long aggregates, long batchMaxMicros, Histogram latency, Histogram appendAge) {
    }

    private final CollectorConfig config;
    private final CollectorMetrics metrics;
    private final EventCodec codec = new EventCodec();
    private final RunPlan plan;
    private final Kind kind;
    private final BlockingQueue<Second> seconds;
    private final Object drainMonitor;
    private final State state;
    private final CompletableFuture<State> result = new CompletableFuture<>();
    private volatile KafkaConsumer<byte[], byte[]> activeConsumer;
    private volatile long stopMicros = Long.MAX_VALUE;
    private volatile long lastRecordNanos;
    private long confirmedAtNanos = NO_CONFIRMATION;
    private volatile long flushSeen;
    private volatile boolean drainRequested;

    CollectorReader(CollectorConfig config, CollectorMetrics metrics, RunPlan plan, Kind kind,
                    BlockingQueue<Second> seconds, Object drainMonitor, long startedAtNanos, long firstSecond) {
        this.config = config;
        this.metrics = metrics;
        this.plan = plan;
        this.kind = kind;
        this.seconds = seconds;
        this.drainMonitor = drainMonitor;
        this.lastRecordNanos = startedAtNanos;
        this.state = new State(config, plan, firstSecond);
    }

    void start() {
        Thread.ofPlatform().daemon().name(kind == Kind.EVENTS ? "collector-events" : "collector-aggregates")
                .start(this::read);
    }

    void requestDrain(boolean requested) {
        if (drainRequested != requested) {
            drainRequested = requested;
            if (!requested) {
                drainMonitor.notifyAll();
            }
        }
    }

    long lastRecordNanos() {
        return lastRecordNanos;
    }

    long flushSeen() {
        return flushSeen;
    }

    boolean drained(long nowNanos, long latestRecordNanos) {
        long confirmed = confirmedAtNanos;
        return confirmed != NO_CONFIRMATION && confirmed >= latestRecordNanos
                && nowNanos >= confirmed && nowNanos - confirmed < DRAIN_FRESH_NANOS;
    }

    void checkFailure() throws InterruptedException {
        if (result.isCompletedExceptionally()) {
            awaitResult();
        }
    }

    long stop(long atMicros) {
        synchronized (drainMonitor) {
            if (stopMicros != Long.MAX_VALUE) {
                return stopMicros;
            }
            stopMicros = atMicros;
            drainMonitor.notifyAll();
        }
        KafkaConsumer<byte[], byte[]> consumer = activeConsumer;
        if (consumer != null) {
            consumer.wakeup();
        }
        return atMicros;
    }

    State awaitResult() throws InterruptedException {
        try {
            return result.get(10, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            throw new IllegalStateException(kind + " reader failed", e.getCause());
        } catch (TimeoutException e) {
            throw new IllegalStateException(kind + " reader did not stop", e);
        }
    }

    private void read() {
        try {
            var consumer = new KafkaConsumer<byte[], byte[]>(consumerConfig());
            activeConsumer = consumer;
            List<TopicPartition> partitions = List.of();
            try {
                try {
                    if (stopMicros == Long.MAX_VALUE) {
                        partitions = assign(consumer);
                    }
                    while (stopMicros == Long.MAX_VALUE) {
                        poll(consumer, partitions);
                    }
                } catch (WakeupException e) {
                    if (stopMicros == Long.MAX_VALUE) {
                        throw e;
                    }
                }
                long lastSecond = Math.floorDiv(stopMicros, 1_000_000);
                while (state.second < lastSecond) {
                    LagSample tail = state.second == lastSecond - 1 && !partitions.isEmpty()
                            ? sampleLag(consumer, partitions) : LagSample.MISSING;
                    publish(tail.sampledAtMicros() != null && tail.sampledAtMicros() / 1_000_000 == lastSecond
                            ? tail : LagSample.MISSING);
                }
                if (state.second == lastSecond) {
                    publish(partitions.isEmpty() ? LagSample.MISSING : sampleLag(consumer, partitions));
                }
            } finally {
                activeConsumer = null;
                consumer.close(CloseOptions.timeout(CLOSE_TIMEOUT));
            }
            result.complete(state);
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            result.completeExceptionally(failure);
        } catch (RuntimeException | Error failure) {
            result.completeExceptionally(failure);
        }
    }

    private List<TopicPartition> assign(KafkaConsumer<byte[], byte[]> consumer) {
        var topics = kind == Kind.EVENTS ? List.of(config.ratedTopic(), config.deadLetterTopic())
                : List.of(config.aggregatesTopic());
        List<TopicPartition> partitions = new ArrayList<>();
        for (String topic : topics) {
            consumer.partitionsFor(topic, Duration.ofSeconds(30))
                    .forEach(p -> partitions.add(new TopicPartition(p.topic(), p.partition())));
        }
        consumer.assign(partitions);
        consumer.seekToBeginning(partitions);
        LOG.info("Reading {} partitions of {} with max.poll.records={}", partitions.size(), topics, MAX_POLL_RECORDS);
        return partitions;
    }

    private void poll(KafkaConsumer<byte[], byte[]> consumer, List<TopicPartition> partitions)
            throws InterruptedException {
        var records = consumer.poll(POLL_TIMEOUT);
        long receiveMicros = plan.nowMicros();
        long receiveWallMicros = records.isEmpty() ? 0 : wallMicros();
        long batchStart = System.nanoTime();
        if (!records.isEmpty()) {
            lastRecordNanos = batchStart;
        }
        long receiveSecond = Math.floorDiv(receiveMicros, 1_000_000);
        if (state.second < receiveSecond) {
            LagSample lag = sampleLag(consumer, partitions);
            long sampleSecond = Math.floorDiv(lag.sampledAtMicros(), 1_000_000);
            while (state.second < receiveSecond) {
                publish(state.second == sampleSecond - 1 ? lag : LagSample.MISSING);
            }
        }

        if (records.isEmpty()) {
            if (drainRequested) {
                confirmDrain(consumer, partitions);
            }
            return;
        }
        if (state.firstReceive == null) {
            state.firstReceive = receiveMicros;
        }
        state.lastReceive = receiveMicros;
        for (var record : records) {
            handle(record, receiveMicros, receiveWallMicros);
        }
        long batchMicros = (System.nanoTime() - batchStart) / 1_000;
        state.batchTimes.recordBatch(batchMicros, receiveMicros >= plan.warmUpEndMicros());
        state.secBatchMax = Math.max(state.secBatchMax, batchMicros);
    }

    /** An empty poll on the owner thread already excludes an in-flight batch. Verify the broker's current LSOs. */
    private void confirmDrain(KafkaConsumer<byte[], byte[]> consumer, List<TopicPartition> partitions)
            throws InterruptedException {
        if (partitions.isEmpty()) {
            return;
        }
        try {
            long started = System.nanoTime();
            Map<TopicPartition, Long> ends = consumer.endOffsets(partitions, POLL_TIMEOUT);
            for (TopicPartition partition : partitions) {
                Long end = ends.get(partition);
                if (end == null || consumer.position(partition, POLL_TIMEOUT) < end) {
                    return;
                }
            }
            // Hold at the empty-poll checkpoint while the coordinator checks both confirmations.
            synchronized (drainMonitor) {
                confirmedAtNanos = started;
                try {
                    long remaining;
                    while (drainRequested && stopMicros == Long.MAX_VALUE
                            && (remaining = DRAIN_FRESH_NANOS - (System.nanoTime() - started)) > 0) {
                        TimeUnit.NANOSECONDS.timedWait(drainMonitor, remaining);
                    }
                } finally {
                    confirmedAtNanos = NO_CONFIRMATION;
                }
            }
        } catch (org.apache.kafka.common.errors.TimeoutException e) {
            // An unconfirmed offset cannot complete the drain. The next empty poll can retry.
        }
    }

    /** Local Kafka lag to the last stable offset, after poll has moved the consumer position. */
    private LagSample sampleLag(KafkaConsumer<?, ?> consumer, List<TopicPartition> partitions) {
        long behind = 0;
        boolean known = true;
        for (TopicPartition partition : partitions) {
            var lag = consumer.currentLag(partition);
            if (lag.isPresent()) {
                behind += lag.getAsLong();
            } else {
                known = false;
            }
        }
        return new LagSample(plan.nowMicros(), known ? behind : null);
    }

    private void publish(LagSample lag) {
        seconds.add(new Second(kind, state.second++, lag, state.secReceived, state.secRated, state.secDuplicates,
                state.secDeadLetters, state.secAggregates, state.secBatchMax,
                state.latency.closeInterval(), state.appendAge.closeInterval()));
        state.secReceived = 0;
        state.secRated = 0;
        state.secDuplicates = 0;
        state.secDeadLetters = 0;
        state.secAggregates = 0;
        state.secBatchMax = 0;
    }

    private void handle(ConsumerRecord<byte[], byte[]> record, long receiveMicros, long receiveWallMicros) {
        String topic = record.topic();
        state.secReceived++;
        state.appendAge.record(receiveWallMicros - record.timestamp() * 1_000, receiveMicros >= plan.warmUpEndMicros());
        try {
            if (topic.equals(config.ratedTopic())) {
                RatedEvent event = codec.decodeRatedEvent(record.value());
                switch (state.ledger.onRated(event)) {
                    case FIRST -> {
                        state.latency.record(receiveMicros, event.scheduledSendTime());
                        state.secRated++;
                        metrics.rated.increment();
                    }
                    case DUPLICATE -> {
                        state.secDuplicates++;
                        metrics.duplicates.increment();
                    }
                    case FLUSH -> flushSeen = state.ledger.distinctFlushEvents();
                }
            } else if (topic.equals(config.aggregatesTopic())) {
                UsageAggregate aggregate = codec.decodeUsageAggregate(record.value());
                state.aggregates.onAggregate(aggregate);
                state.secAggregates++;
                metrics.aggregates.increment();
            } else {
                DeadLetter deadLetter = codec.decodeDeadLetter(record.value());
                state.ledger.onDeadLetter(deadLetter);
                state.secDeadLetters++;
                metrics.deadLetters.increment();
            }
        } catch (RuntimeException e) {
            if (state.undecodable.merge(topic, 1L, Long::sum) <= 10) {
                LOG.warn("Undecodable record in {} at offset {}: {}", topic, record.offset(), e.toString());
            }
        }
    }

    private Map<String, Object> consumerConfig() {
        Map<String, Object> props = new LinkedHashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.CLIENT_ID_CONFIG, kind == Kind.EVENTS ? "collector-events" : "collector-aggregates");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, MAX_POLL_RECORDS);
        return props;
    }

    private static long wallMicros() {
        Instant now = Instant.now();
        return now.getEpochSecond() * 1_000_000 + now.getNano() / 1_000;
    }

    /** Once the reader stops, this state is handed to the coordinator for the final results. */
    static final class State {
        final LatencyRecorder latency;
        final DurationRecorder appendAge = new DurationRecorder();
        final EventLedger ledger = new EventLedger();
        final AggregateCheck aggregates;
        final CollectorValidity batchTimes;
        final Map<String, Long> undecodable = new TreeMap<>();
        Long firstReceive;
        Long lastReceive;
        private long second;
        private long secReceived;
        private long secRated;
        private long secDuplicates;
        private long secDeadLetters;
        private long secAggregates;
        private long secBatchMax;

        State(CollectorConfig config, RunPlan plan, long firstSecond) {
            latency = new LatencyRecorder(plan.warmUpEndMicros());
            aggregates = new AggregateCheck(plan.startEpochMicros());
            batchTimes = new CollectorValidity(config.validity());
            second = firstSecond;
        }
    }
}
