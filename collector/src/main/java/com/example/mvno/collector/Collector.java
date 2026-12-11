package com.example.mvno.collector;

import com.example.mvno.common.codec.EventCodec;
import com.example.mvno.common.model.DeadLetter;
import com.example.mvno.common.model.RatedEvent;
import com.example.mvno.common.model.UsageAggregate;
import com.example.mvno.common.run.ExpectedReport;
import com.example.mvno.common.run.LagSummary;
import com.example.mvno.common.run.RunFiles;
import com.example.mvno.common.run.RunPlan;
import io.micrometer.core.instrument.MeterRegistry;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.HdrHistogram.Histogram;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * One collector run. Waits for the generator's {@code run-plan.json}, reads the three output topics from the beginning
 * until the end of the run (see {@link EndOfRun}), and writes the results into the run directory.
 *
 * <p>One consumer, one thread, partitions assigned (no consumer group, no rebalances, no commits), read_committed so
 * that only committed output of a transactional producer counts. The receive time of a record is read once right after
 * {@code poll()} returned its batch, on the run clock of the generator ({@link RunPlan#nowMicros()}: the generator's
 * t0 plus the shared monotonic clock), the same timeline as {@code scheduledSendTime}.
 */
public final class Collector {

    private static final Logger LOG = LoggerFactory.getLogger(Collector.class);
    private static final Duration POLL_TIMEOUT = Duration.ofMillis(100);
    private static final Duration FILE_POLL = Duration.ofMillis(100);
    static final String MARKS = "marks.json";
    static final String ENVIRONMENT = "environment.json";

    private final CollectorConfig config;
    private final CollectorMetrics metrics;
    private final EventCodec codec = new EventCodec();

    public Collector(CollectorConfig config, MeterRegistry registry) {
        this.config = config;
        this.metrics = new CollectorMetrics(registry);
    }

    /** Mutable state of the run; only the poll-loop thread touches it. */
    private final class Run {
        final RunPlan plan;
        final LatencyRecorder latency;
        final DurationRecorder appendAge = new DurationRecorder();
        final EventLedger ledger = new EventLedger();
        final AggregateCheck aggregates;
        final CollectorValidity validity = new CollectorValidity(config.validity());
        final List<IntervalRow> rows = new ArrayList<>();
        final Map<String, Long> undecodable = new TreeMap<>();
        final ResultWriter writer;
        long second;
        long secRated;
        long secDuplicates;
        long secDeadLetters;
        long secAggregates;
        long secReceived;
        long secBatchMax;
        Long firstReceive;
        Long lastReceive;

        Run(RunPlan plan, ResultWriter writer, long nowMicros) {
            this.plan = plan;
            this.latency = new LatencyRecorder(plan.warmUpEndMicros());
            this.aggregates = new AggregateCheck(plan.startEpochMicros());
            this.writer = writer;
            this.second = Math.floorDiv(nowMicros, 1_000_000);
        }

        boolean afterWarmUp(long epochMicros) {
            return epochMicros >= plan.warmUpEndMicros();
        }
    }

    public Summary run() throws InterruptedException {
        LOG.info("Collector config: {}", config);
        RunPlan plan = RunPlan.read(waitForFile(config.runDir().resolve(RunFiles.RUN_PLAN), config.planWait()));
        LOG.info("Run plan: {} t0={} warm-up end={} planned end={}, {} partitions, {} bursts, overrides {}",
                plan.scenario(), plan.startEpochMicros(), plan.warmUpEndMicros(), plan.plannedEndMicros(),
                plan.partitions(), plan.bursts().size(), plan.overrides());

        List<String> topics = List.of(config.ratedTopic(), config.aggregatesTopic(), config.deadLetterTopic());
        EndOfRun.State end;
        Run run;
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(consumerConfig());
             ResultWriter writer = new ResultWriter(config.runDir(), plan.startEpochMicros() / 1_000)) {
            List<TopicPartition> partitions = new ArrayList<>();
            for (String topic : topics) {
                consumer.partitionsFor(topic, Duration.ofSeconds(30))
                        .forEach(p -> partitions.add(new TopicPartition(p.topic(), p.partition())));
            }
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            LOG.info("Reading {} partitions of {}", partitions.size(), topics);

            run = new Run(plan, writer, plan.nowMicros());
            long start = System.nanoTime();
            EndOfRun endOfRun = new EndOfRun(plan.partitions(), start, config.quietPeriod().toNanos(),
                    config.timeout().toNanos(), config.idleTimeout().toNanos());
            do {
                ConsumerRecords<byte[], byte[]> records = consumer.poll(POLL_TIMEOUT);
                long receiveMicros = plan.nowMicros(); // run clock: same timeline as scheduledSendTime
                long receiveWallMicros = wallMicros();  // broker append times are wall clock
                long batchStart = System.nanoTime();
                closeSecondsBefore(run, receiveMicros, consumer, partitions);
                if (!records.isEmpty()) {
                    endOfRun.onRecords(batchStart);
                    if (run.firstReceive == null) {
                        run.firstReceive = receiveMicros;
                    }
                    run.lastReceive = receiveMicros;
                    for (ConsumerRecord<byte[], byte[]> record : records) {
                        handle(run, record, receiveMicros, receiveWallMicros);
                    }
                    long batchMicros = (System.nanoTime() - batchStart) / 1_000;
                    run.validity.recordBatch(batchMicros, run.afterWarmUp(receiveMicros));
                    run.secBatchMax = Math.max(run.secBatchMax, batchMicros);
                }
                end = endOfRun.state(System.nanoTime(), run.ledger.distinctFlushEvents());
            } while (end == EndOfRun.State.RUNNING);
            closeSecond(run, consumer, partitions); // the last, partial second
            LOG.info("End of run: {} ({} flush events of {}, {} rated events)", end,
                    run.ledger.distinctFlushEvents(), plan.partitions(), run.ledger.distinctRated());
            run.writer.timeseries(run.rows);
            Summary summary = summarize(run, end, topics);
            run.writer.summary(summary);
            LOG.info("Wrote {}: valid={} {} lost={} duplicates={} p99={} us", ResultWriter.SUMMARY, summary.valid(),
                    summary.invalidReasons(), summary.events() == null ? "?" : summary.events().lost(),
                    summary.events() == null ? "?" : summary.events().duplicates(), summary.latency().p99Micros());
            return summary;
        }
    }

    private void handle(Run run, ConsumerRecord<byte[], byte[]> record, long receiveMicros, long receiveWallMicros) {
        String topic = record.topic();
        run.secReceived++;
        run.appendAge.record(receiveWallMicros - record.timestamp() * 1_000, run.afterWarmUp(receiveMicros));
        try {
            if (topic.equals(config.ratedTopic())) {
                RatedEvent event = codec.decodeRatedEvent(record.value());
                switch (run.ledger.onRated(event)) {
                    case FIRST -> {
                        run.latency.record(receiveMicros, event.scheduledSendTime());
                        run.secRated++;
                        metrics.rated.increment();
                    }
                    case DUPLICATE -> {
                        run.secDuplicates++;
                        metrics.duplicates.increment();
                    }
                    case FLUSH -> LOG.debug("flush event {} from partition {}", event.eventId(), record.partition());
                }
            } else if (topic.equals(config.aggregatesTopic())) {
                UsageAggregate aggregate = codec.decodeUsageAggregate(record.value());
                run.aggregates.onAggregate(aggregate);
                run.secAggregates++;
                metrics.aggregates.increment();
            } else {
                DeadLetter deadLetter = codec.decodeDeadLetter(record.value());
                run.ledger.onDeadLetter(deadLetter);
                run.secDeadLetters++;
                metrics.deadLetters.increment();
            }
        } catch (RuntimeException e) {
            if (run.undecodable.merge(topic, 1L, Long::sum) <= 10) {
                LOG.warn("Undecodable record in {} at offset {}: {}", topic, record.offset(), e.toString());
            }
        }
    }

    /** Closes every second before the one that contains {@code nowMicros}. */
    private void closeSecondsBefore(Run run, long nowMicros, KafkaConsumer<?, ?> consumer,
                                    List<TopicPartition> partitions) {
        long nowSecond = Math.floorDiv(nowMicros, 1_000_000);
        while (run.second < nowSecond) {
            closeSecond(run, consumer, partitions);
            run.second++;
        }
    }

    private void closeSecond(Run run, KafkaConsumer<?, ?> consumer, List<TopicPartition> partitions) {
        long epochSecond = run.second;
        boolean afterWarmUp = run.afterWarmUp(epochSecond * 1_000_000);
        Histogram latency = run.latency.closeInterval();
        Histogram appendAge = run.appendAge.closeInterval();
        run.writer.interval(epochSecond, latency);
        CollectorValidity.Sample sample = run.validity.sample(epochSecond, run.secReceived,
                recordsBehind(consumer, partitions), afterWarmUp);
        IntervalRow row = new IntervalRow(
                epochSecond, epochSecond - Math.floorDiv(run.plan.startEpochMicros(), 1_000_000),
                run.plan.levelAt(epochSecond * 1_000_000), !afterWarmUp,
                run.secRated, run.secDuplicates, run.secDeadLetters, run.secAggregates,
                IntervalRow.percentile(latency, 50), IntervalRow.percentile(latency, 90),
                IntervalRow.percentile(latency, 99), IntervalRow.percentile(latency, 99.9), latency.getMaxValue(),
                sample.recordsBehind(), sample.behindSeconds() == null ? null : sample.behindSeconds() * 1_000,
                run.secBatchMax, IntervalRow.percentile(appendAge, 99), appendAge.getMaxValue(), sample.violation());
        run.rows.add(row);
        metrics.update(row, run.ledger.distinctFlushEvents());
        if (epochSecond % 5 == 0 || sample.violation()) {
            LOG.info("t={}s {} rated={}/s dup={} dl={} agg={} latency p50={}us p99={}us max={}us behind={} batchMax={}us{}",
                    row.tSecond(), row.level(), row.rated(), row.duplicates(), row.deadLetters(), row.aggregates(),
                    row.p50Micros(), row.p99Micros(), row.maxMicros(), row.recordsBehind(), row.batchMaxMicros(),
                    sample.violation() ? " COLLECTOR BEHIND" : "");
        }
        run.secRated = 0;
        run.secDuplicates = 0;
        run.secDeadLetters = 0;
        run.secAggregates = 0;
        run.secReceived = 0;
        run.secBatchMax = 0;
    }

    /** Records not yet read on all assigned partitions (local consumer state, no broker call). */
    private static long recordsBehind(KafkaConsumer<?, ?> consumer, List<TopicPartition> partitions) {
        long behind = 0;
        for (TopicPartition tp : partitions) {
            OptionalLong lag = consumer.currentLag(tp);
            if (lag.isPresent()) {
                behind += lag.getAsLong();
            }
        }
        return behind;
    }

    private Summary summarize(Run run, EndOfRun.State end, List<String> topics) throws InterruptedException {
        List<String> invalid = new ArrayList<>();
        if (end != EndOfRun.State.DONE) {
            invalid.add("incomplete: " + end + " (" + run.ledger.distinctFlushEvents() + " of "
                    + run.plan.partitions() + " flush events)");
        }
        Path expectedFile = config.runDir().resolve(RunFiles.EXPECTED);
        Path validIdsFile = config.runDir().resolve(RunFiles.VALID_IDS);
        ExpectedReport expected = null;
        if (waitForFileOrNull(expectedFile, config.expectedWait()) != null && Files.exists(validIdsFile)) {
            expected = ExpectedReport.read(expectedFile);
        } else {
            invalid.add("generator report missing (" + RunFiles.EXPECTED + " / " + RunFiles.VALID_IDS + ")");
        }

        EventLedger.Result events = null;
        AggregateCheck.Result aggregates = null;
        Summary.Generator generator = null;
        if (expected != null) {
            events = run.ledger.result(RunFiles.readValidIds(validIdsFile), expected);
            Long lateDropped = new PipelineMetricsScraper().lateEventsDropped(config.pipelineMetricsUrls());
            aggregates = run.aggregates.result(events.expectedTotals(), lateDropped, config.expectAggregates());
            generator = new Summary.Generator(expected.valid(), expected.invalidReasons(),
                    expected.sendLagAfterWarmUp(), expected.eventsSent(), expected.eventsAcked());
            if (!expected.valid()) {
                invalid.add("generator run invalid: " + expected.invalidReasons());
            }
        }
        CollectorValidity.Result collector = run.validity.result();
        invalid.addAll(collector.reasons());
        Summary.Retention retention = retention(topics);
        if (!retention.ok()) {
            invalid.add("retention deleted data: log start offsets " + retention.nonZeroLogStartOffsets());
        }
        if (run.latency.negative() > 0) {
            invalid.add(run.latency.negative() + " negative latencies: generator and collector do not share a clock");
        }
        if (!run.undecodable.isEmpty()) {
            invalid.add("undecodable output records: " + run.undecodable);
        }

        List<RecoveryAnalyzer.Second> seconds = run.rows.stream()
                .map(r -> new RecoveryAnalyzer.Second(r.epochSecond(), r.level(), r.rated(), r.p99Micros()))
                .toList();
        RecoveryAnalyzer.Result recovery = new RecoveryAnalyzer(config.recovery())
                .analyze(seconds, run.plan, RecoveryAnalyzer.references(run.plan, marks()));

        Map<String, String> files = new LinkedHashMap<>();
        files.put("runPlan", RunFiles.RUN_PLAN);
        files.put("expected", expected == null ? null : RunFiles.EXPECTED);
        files.put("validIds", expected == null ? null : RunFiles.VALID_IDS);
        files.put("latencyLog", ResultWriter.LATENCY_LOG);
        files.put("timeseries", ResultWriter.TIMESERIES);
        files.put("environment", Files.exists(config.runDir().resolve(ENVIRONMENT)) ? ENVIRONMENT : null);

        return new Summary(
                config.scenario(), config.variant(), config.runId(), config.gitCommit(), Instant.now().toString(),
                run.plan.overrides().isEmpty(), run.plan.overrides(),
                invalid.isEmpty(), List.copyOf(invalid), end.name(), files,
                new Summary.Times(run.plan.startEpochMicros(), run.plan.warmUpEndMicros(),
                        run.plan.plannedEndMicros(), run.firstReceive, run.lastReceive),
                latency(run.latency),
                throughput(run),
                events, aggregates, recovery, collector, LagSummary.of(run.appendAge.total()), retention,
                run.undecodable, generator, runtime(), environment());
    }

    private static Summary.Latency latency(LatencyRecorder recorder) {
        Histogram h = recorder.afterWarmUp();
        return new Summary.Latency(h.getTotalCount(), IntervalRow.percentile(h, 50), IntervalRow.percentile(h, 90),
                IntervalRow.percentile(h, 99), IntervalRow.percentile(h, 99.9), IntervalRow.percentile(h, 99.99),
                h.getMaxValue(), h.getTotalCount() == 0 ? 0 : h.getMean(), recorder.negative(), recorder.clipped());
    }

    private static Summary.Throughput throughput(Run run) {
        long seconds = 0;
        long total = 0;
        long peak = 0;
        for (IntervalRow r : run.rows) {
            if (!r.warmUp() && r.epochSecond() * 1_000_000 < run.plan.plannedEndMicros()) {
                seconds++;
                total += r.rated();
            }
            peak = Math.max(peak, r.rated());
        }
        return new Summary.Throughput(seconds == 0 ? 0 : (double) total / seconds, peak, seconds);
    }

    /** Log start offsets of the four topics; all must still be 0 (nothing deleted by retention during the run). */
    private Summary.Retention retention(List<String> outputTopics) throws InterruptedException {
        List<String> topics = new ArrayList<>(outputTopics);
        topics.add(config.inputTopic());
        Map<String, Long> nonZero = new TreeMap<>();
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers()))) {
            Map<TopicPartition, OffsetSpec> request = new LinkedHashMap<>();
            admin.describeTopics(topics).allTopicNames().get(30, TimeUnit.SECONDS).values().forEach(d ->
                    d.partitions().forEach(p -> request.put(new TopicPartition(d.name(), p.partition()),
                            OffsetSpec.earliest())));
            admin.listOffsets(request).all().get(30, TimeUnit.SECONDS).forEach((tp, info) -> {
                if (info.offset() > 0) {
                    nonZero.put(tp.toString(), info.offset());
                }
            });
        } catch (ExecutionException | TimeoutException e) {
            LOG.warn("Cannot read log start offsets: {}", e.toString());
            nonZero.put("unknown (" + e.getClass().getSimpleName() + ")", -1L);
        }
        return new Summary.Retention(nonZero.isEmpty(), nonZero);
    }

    /** Optional extra reference points for the recovery time, e.g. an instance restart (Phase 7). */
    private List<RecoveryAnalyzer.Reference> marks() {
        Path file = config.runDir().resolve(MARKS);
        if (!Files.exists(file)) {
            return List.of();
        }
        List<RecoveryAnalyzer.Reference> marks = new ArrayList<>();
        for (JsonNode mark : RunFiles.readJson(file, JsonNode.class)) {
            marks.add(new RecoveryAnalyzer.Reference(mark.get("name").asString(), mark.get("epochMicros").asLong(),
                    Long.MAX_VALUE));
        }
        return marks;
    }

    private JsonNode environment() {
        Path file = config.runDir().resolve(ENVIRONMENT);
        return Files.exists(file) ? RunFiles.readJson(file, JsonNode.class) : null;
    }

    private static Map<String, Object> runtime() {
        Map<String, Object> runtime = new LinkedHashMap<>();
        runtime.put("jdk", Runtime.version().toString());
        runtime.put("vm", System.getProperty("java.vm.name") + " " + System.getProperty("java.vm.version"));
        runtime.put("jvmArguments", ManagementFactory.getRuntimeMXBean().getInputArguments());
        runtime.put("availableProcessors", Runtime.getRuntime().availableProcessors());
        runtime.put("maxHeapBytes", Runtime.getRuntime().maxMemory());
        return runtime;
    }

    private Map<String, Object> consumerConfig() {
        Map<String, Object> props = new LinkedHashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.CLIENT_ID_CONFIG, "collector");
        return props;
    }

    private static Path waitForFile(Path file, Duration timeout) throws InterruptedException {
        Path found = waitForFileOrNull(file, timeout);
        if (found == null) {
            throw new IllegalStateException("No " + file + " after " + timeout);
        }
        return found;
    }

    private static Path waitForFileOrNull(Path file, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        LOG.info("Waiting for {}", file);
        while (!Files.exists(file)) {
            if (System.nanoTime() - deadline >= 0) {
                return null;
            }
            Thread.sleep(FILE_POLL);
        }
        return file;
    }

    private static long wallMicros() {
        Instant now = Instant.now();
        return now.getEpochSecond() * 1_000_000 + now.getNano() / 1_000;
    }
}
