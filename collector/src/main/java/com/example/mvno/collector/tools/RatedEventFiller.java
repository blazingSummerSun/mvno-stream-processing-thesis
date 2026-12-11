package com.example.mvno.collector.tools;

import com.example.mvno.common.codec.EventCodec;
import com.example.mvno.common.model.ControlEvents;
import com.example.mvno.common.model.EventType;
import com.example.mvno.common.model.RatedEvent;
import com.example.mvno.common.model.RejectReason;
import com.example.mvno.common.reference.ReferenceData;
import com.example.mvno.common.run.ExpectedReport;
import com.example.mvno.common.run.LagSummary;
import com.example.mvno.common.run.RunFiles;
import com.example.mvno.common.run.RunPlan;
import com.example.mvno.common.run.TypeTotals;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.roaringbitmap.longlong.Roaring64Bitmap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Capacity measurement of the collector (drain test), not part of a run: fills {@code rated-events} as fast as possible
 * with {@code FILL_COUNT} realistic rated events plus one flush event per partition, and writes the run files a
 * generator would write (run-plan.json, valid-ids.bin, expected.json) into {@code COLLECTOR_RUN_DIR}. A collector
 * started afterwards reads the full topic at its maximum rate; its timeseries.csv shows that rate. Latency values of
 * such a run are meaningless.
 */
public final class RatedEventFiller {

    private static final Logger LOG = LoggerFactory.getLogger(RatedEventFiller.class);

    private RatedEventFiller() {
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> env = System.getenv();
        String bootstrap = env.getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094");
        String topic = env.getOrDefault("FILL_TOPIC", "rated-events");
        long count = Long.parseLong(env.getOrDefault("FILL_COUNT", "20000000"));
        int partitions = Integer.parseInt(env.getOrDefault("FILL_PARTITIONS", "12"));
        Path runDir = Path.of(env.getOrDefault("COLLECTOR_RUN_DIR", "results/measurements/collector-drain"));

        long t0 = epochMicros();
        new RunPlan("collector-drain", 1, 1, Map.of("FILL_COUNT", Long.toString(count)), topic, partitions, t0,
                System.nanoTime(), t0,
                t0 + 1_000_000, List.of(new RunPlan.Segment(t0, t0 + 1_000_000, "normal", 1)))
                .write(runDir.resolve(RunFiles.RUN_PLAN));

        Map<String, Object> props = Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
                ProducerConfig.LINGER_MS_CONFIG, 5,
                ProducerConfig.BATCH_SIZE_CONFIG, 131072,
                ProducerConfig.BUFFER_MEMORY_CONFIG, 256L * 1024 * 1024,
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName(),
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        EventCodec codec = new EventCodec();
        SplittableRandom random = new SplittableRandom(1);
        EventType[] types = EventType.values();
        Map<EventType, TypeTotals> totals = new EnumMap<>(EventType.class);
        for (EventType type : types) {
            totals.put(type, TypeTotals.ZERO);
        }
        AtomicLong errors = new AtomicLong();
        long start = System.nanoTime();
        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(props)) {
            for (long id = 1; id <= count; id++) {
                EventType type = types[(int) (id % types.length)];
                RatedEvent e = new RatedEvent(id, type, ReferenceData.msisdnOf(1 + random.nextInt(999_999)), t0, t0,
                        type == EventType.VOICE ? 1 + random.nextInt(600) : 0,
                        type == EventType.DATA ? 1 + random.nextInt(5_000_000) : 0,
                        type == EventType.SMS ? 1 + random.nextInt(3) : 0,
                        1 + random.nextInt(20), random.nextInt(1_000_000));
                totals.merge(type, TypeTotals.ZERO.plus(e), TypeTotals::plus);
                producer.send(new ProducerRecord<>(topic, e.msisdn().getBytes(StandardCharsets.US_ASCII),
                        codec.encode(e)), (m, ex) -> {
                            if (ex != null) {
                                errors.incrementAndGet();
                            }
                        });
                if (id % 1_000_000 == 0) {
                    LOG.info("{} events sent", id);
                }
            }
            for (int p = 0; p < partitions; p++) {
                RatedEvent flush = new RatedEvent(count + 1 + p, EventType.SMS, ControlEvents.FLUSH_MSISDN, t0, t0,
                        0, 0, 1, 1, 0);
                producer.send(new ProducerRecord<>(topic, p, null, (byte[]) null, codec.encode(flush)));
            }
            producer.flush();
        }
        double seconds = (System.nanoTime() - start) / 1e9;
        LOG.info("Filled {} with {} events in {} s ({} events/s), {} errors", topic, count,
                Math.round(seconds), Math.round(count / seconds), errors.get());

        Roaring64Bitmap ids = new Roaring64Bitmap();
        ids.addRange(1, count + 1);
        RunFiles.writeValidIds(runDir.resolve(RunFiles.VALID_IDS), ids);
        Map<RejectReason, Long> rejected = new EnumMap<>(RejectReason.class);
        for (RejectReason reason : RejectReason.values()) {
            rejected.put(reason, 0L);
        }
        long cost = totals.values().stream().mapToLong(TypeTotals::costMicros).sum();
        new ExpectedReport("collector-drain", 1, 1, Map.of("FILL_COUNT", Long.toString(count)), topic, partitions,
                t0, epochMicros(), t0, 1, count, count, count + partitions, count + partitions, errors.get(), count,
                rejected, totals, cost, new ExpectedReport.PartitionLoad(List.of(), 0),
                new ExpectedReport.Flush(ControlEvents.FLUSH_MSISDN, count + 1, partitions, t0),
                LagSummary.EMPTY, LagSummary.EMPTY, Map.of(), errors.get() == 0, List.of())
                .write(runDir.resolve(RunFiles.EXPECTED));
    }

    private static long epochMicros() {
        Instant now = Instant.now();
        return now.getEpochSecond() * 1_000_000 + now.getNano() / 1_000;
    }
}
