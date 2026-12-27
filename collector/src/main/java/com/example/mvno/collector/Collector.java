package com.example.mvno.collector;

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
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.HdrHistogram.Histogram;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * One collector run. Waits for the generator's {@code run-plan.json}, reads the three output topics from the beginning
 * until the end of the run (see {@link EndOfRun}), and writes the results into the run directory.
 *
 * <p>Two independent readers use read_committed and manual partition assignment. Each takes a receive time right after
 * {@code poll()} returned its batch, on the run clock of the generator ({@link RunPlan#nowMicros()}: the generator's
 * t0 plus the shared monotonic clock), the same timeline as {@code scheduledSendTime}.
 */
public final class Collector {

    private static final Logger LOG = LoggerFactory.getLogger(Collector.class);
    private static final Duration FILE_POLL = Duration.ofMillis(100);
    static final String MARKS = "marks.json";
    static final String ENVIRONMENT = "environment.json";

    private final CollectorConfig config;
    private final CollectorMetrics metrics;

    public Collector(CollectorConfig config, MeterRegistry registry) {
        this.config = config;
        this.metrics = new CollectorMetrics(registry);
    }

    public Summary run() throws InterruptedException {
        LOG.info("Collector config: {}", config);
        RunPlan plan = RunPlan.read(waitForFile(config.runDir().resolve(RunFiles.RUN_PLAN), config.planWait()));
        LOG.info("Run plan: {} t0={} warm-up end={} planned end={}, {} partitions, {} bursts, overrides {}",
                plan.scenario(), plan.startEpochMicros(), plan.warmUpEndMicros(), plan.plannedEndMicros(),
                plan.partitions(), plan.bursts().size(), plan.overrides());
        long startNanos = System.nanoTime();
        long firstSecond = Math.floorDiv(plan.nowMicros(), 1_000_000);
        var seconds = new LinkedBlockingQueue<CollectorReader.Second>();
        var drainMonitor = new Object();
        var events = new CollectorReader(config, metrics, plan, CollectorReader.Kind.EVENTS,
                seconds, drainMonitor, startNanos, firstSecond);
        var aggregates = new CollectorReader(config, metrics, plan, CollectorReader.Kind.AGGREGATES,
                seconds, drainMonitor, startNanos, firstSecond);
        var endOfRun = new EndOfRun(plan.partitions(), startNanos, config.quietPeriod().toNanos(),
                config.timeout().toNanos(), config.idleTimeout().toNanos());

        try (ResultWriter writer = new ResultWriter(config.runDir(), plan.startEpochMicros() / 1_000)) {
            var timeline = new CollectorTimeline(plan, writer, metrics, config.validity(), firstSecond);
            EndOfRun.State end;
            long stopMicros;
            events.start();
            aggregates.start();
            try {
                do {
                    var second = seconds.poll(100, TimeUnit.MILLISECONDS);
                    if (second != null) {
                        timeline.accept(second);
                        while ((second = seconds.poll()) != null) {
                            timeline.accept(second);
                        }
                    }
                    events.checkFailure();
                    aggregates.checkFailure();
                    long flushSeen = events.flushSeen();
                    timeline.publish(plan.nowMicros(), flushSeen);
                    synchronized (drainMonitor) {
                        long latestRecord = Math.max(events.lastRecordNanos(), aggregates.lastRecordNanos());
                        long now = System.nanoTime();
                        endOfRun.onRecords(latestRecord);
                        boolean quiet = endOfRun.readyToCheckDrain(now, flushSeen);
                        events.requestDrain(quiet);
                        aggregates.requestDrain(quiet);
                        end = endOfRun.state(now, flushSeen,
                                events.drained(now, latestRecord) && aggregates.drained(now, latestRecord));
                        if (end != EndOfRun.State.RUNNING) {
                            stopMicros = plan.nowMicros();
                            events.stop(stopMicros);
                            aggregates.stop(stopMicros);
                        }
                    }
                } while (end == EndOfRun.State.RUNNING);
            } finally {
                stopMicros = events.stop(plan.nowMicros());
                aggregates.stop(stopMicros);
            }
            var eventState = events.awaitResult();
            var aggregateState = aggregates.awaitResult();
            CollectorReader.Second second;
            while ((second = seconds.poll()) != null) {
                timeline.accept(second);
            }
            timeline.finish(stopMicros, events.flushSeen());
            timeline.validity.mergeBatchTimes(eventState.batchTimes);
            timeline.validity.mergeBatchTimes(aggregateState.batchTimes);
            LOG.info("End of run: {} ({} flush events of {}, {} rated events)", end,
                    events.flushSeen(), plan.partitions(), eventState.ledger.distinctRated());
            writer.timeseries(timeline.rows);
            Summary summary = summarize(plan, timeline, eventState, aggregateState, end);
            writer.summary(summary);
            LOG.info("Wrote {}: valid={} {} lost={} duplicates={} p99={} us", ResultWriter.SUMMARY, summary.valid(),
                    summary.invalidReasons(), summary.events() == null ? "?" : summary.events().lost(),
                    summary.events() == null ? "?" : summary.events().duplicates(), summary.latency().p99Micros());
            return summary;
        }
    }

    private Summary summarize(RunPlan plan, CollectorTimeline timeline, CollectorReader.State eventState,
                              CollectorReader.State aggregateState, EndOfRun.State end) throws InterruptedException {
        List<String> invalid = new ArrayList<>();
        if (end != EndOfRun.State.DONE) {
            invalid.add("incomplete: " + end + " (" + eventState.ledger.distinctFlushEvents() + " of "
                    + plan.partitions() + " flush events)");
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
            events = eventState.ledger.result(RunFiles.readValidIds(validIdsFile), expected);
            Long lateDropped = new PipelineMetricsScraper().lateEventsDropped(config.pipelineMetricsUrls());
            aggregates = aggregateState.aggregates.result(events.expectedTotals(), lateDropped, config.expectAggregates());
            generator = new Summary.Generator(expected.valid(), expected.invalidReasons(),
                    expected.sendLagAfterWarmUp(), expected.eventsSent(), expected.eventsAcked());
            if (!expected.valid()) {
                invalid.add("generator run invalid: " + expected.invalidReasons());
            }
        }
        CollectorValidity.Result collector = timeline.validity.result();
        invalid.addAll(collector.reasons());
        Summary.Retention retention = retention(List.of(config.ratedTopic(), config.aggregatesTopic(), config.deadLetterTopic()));
        if (!retention.ok()) {
            invalid.add("retention deleted data: log start offsets " + retention.nonZeroLogStartOffsets());
        }
        if (eventState.latency.negative() > 0) {
            invalid.add(eventState.latency.negative() + " negative latencies: generator and collector do not share a clock");
        }
        Map<String, Long> undecodable = new TreeMap<>(eventState.undecodable);
        aggregateState.undecodable.forEach((topic, count) -> undecodable.merge(topic, count, Long::sum));
        if (!undecodable.isEmpty()) {
            invalid.add("undecodable output records: " + undecodable);
        }
        Histogram appendAge = eventState.appendAge.total();
        appendAge.add(aggregateState.appendAge.total());

        List<RecoveryAnalyzer.Second> seconds = timeline.rows.stream()
                .map(r -> new RecoveryAnalyzer.Second(r.epochSecond(), r.level(), r.rated(), r.p99Micros()))
                .toList();
        RecoveryAnalyzer.Result recovery = new RecoveryAnalyzer(config.recovery())
                .analyze(seconds, plan, RecoveryAnalyzer.references(plan, marks()));

        Map<String, String> files = new LinkedHashMap<>();
        files.put("runPlan", RunFiles.RUN_PLAN);
        files.put("expected", expected == null ? null : RunFiles.EXPECTED);
        files.put("validIds", expected == null ? null : RunFiles.VALID_IDS);
        files.put("latencyLog", ResultWriter.LATENCY_LOG);
        files.put("timeseries", ResultWriter.TIMESERIES);
        files.put("environment", Files.exists(config.runDir().resolve(ENVIRONMENT)) ? ENVIRONMENT : null);

        return new Summary(
                config.scenario(), config.variant(), config.runId(), config.gitCommit(), Instant.now().toString(),
                plan.overrides().isEmpty(), plan.overrides(),
                invalid.isEmpty(), List.copyOf(invalid), end.name(), files,
                new Summary.Times(plan.startEpochMicros(), plan.warmUpEndMicros(),
                        plan.plannedEndMicros(),
                        receiveBound(eventState.firstReceive, aggregateState.firstReceive, true),
                        receiveBound(eventState.lastReceive, aggregateState.lastReceive, false)),
                latency(eventState.latency),
                throughput(plan, timeline.rows),
                events, aggregates, recovery, collector, timeline.lagSampling(), LagSummary.of(appendAge), retention,
                undecodable, generator, runtime(), environment());
    }

    private static Long receiveBound(Long events, Long aggregates, boolean first) {
        if (events == null) {
            return aggregates;
        }
        if (aggregates == null) {
            return events;
        }
        return first ? Math.min(events, aggregates) : Math.max(events, aggregates);
    }

    private static Summary.Latency latency(LatencyRecorder recorder) {
        Histogram h = recorder.afterWarmUp();
        return new Summary.Latency(h.getTotalCount(), IntervalRow.percentile(h, 50), IntervalRow.percentile(h, 90),
                IntervalRow.percentile(h, 99), IntervalRow.percentile(h, 99.9), IntervalRow.percentile(h, 99.99),
                h.getMaxValue(), h.getTotalCount() == 0 ? 0 : h.getMean(), recorder.negative(), recorder.clipped());
    }

    private static Summary.Throughput throughput(RunPlan plan, List<IntervalRow> rows) {
        long seconds = 0;
        long total = 0;
        long peak = 0;
        for (IntervalRow r : rows) {
            if (!r.warmUp() && r.epochSecond() * 1_000_000 < plan.plannedEndMicros()) {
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
}
