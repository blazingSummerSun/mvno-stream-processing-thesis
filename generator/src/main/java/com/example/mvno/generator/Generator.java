package com.example.mvno.generator;

import com.example.mvno.common.codec.EventCodec;
import com.example.mvno.common.model.ControlEvents;
import com.example.mvno.common.process.EventProcessor;
import com.example.mvno.common.reference.ReferenceData;
import com.example.mvno.common.run.ExpectedReport;
import com.example.mvno.common.run.LagSummary;
import com.example.mvno.common.run.RunFiles;
import com.example.mvno.common.run.RunPlan;
import com.example.mvno.generator.event.EventFactory;
import com.example.mvno.generator.expected.ExpectedTotals;
import com.example.mvno.generator.metrics.GeneratorMetrics;
import com.example.mvno.generator.rate.ArrivalProcess;
import com.example.mvno.generator.rate.MmppConfig;
import com.example.mvno.generator.rate.MmppPath;
import com.example.mvno.generator.scenario.Scenario;
import com.example.mvno.generator.schedule.Chunk;
import com.example.mvno.generator.schedule.EventSink;
import com.example.mvno.generator.schedule.EventSource;
import com.example.mvno.generator.schedule.OpenLoopScheduler;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * One generator run: builds the arrival process and events from the scenario, sends them open-loop to the sink
 * and returns the {@link ExpectedReport}. Independent of Kafka (the sink is passed in), so it can be tested.
 */
public final class Generator {

    private static final Logger LOG = LoggerFactory.getLogger(Generator.class);
    private static final int CHUNK_SIZE = 1024;
    private static final int QUEUE_CHUNKS = 64;

    private final Scenario scenario;
    private final GeneratorConfig config;
    private final int partitions;
    private final Map<String, Object> producerConfig;

    public Generator(Scenario scenario, GeneratorConfig config, int partitions, Map<String, Object> producerConfig) {
        this.scenario = scenario;
        this.config = config;
        this.partitions = partitions;
        this.producerConfig = producerConfig;
    }

    /**
     * Runs the scenario.
     *
     * @param sinkFactory creates the sink with the metrics it must report acknowledgements and errors to
     */
    public ExpectedReport run(MeterRegistry registry, Function<GeneratorMetrics, EventSink> sinkFactory)
            throws InterruptedException {
        long horizonNanos = scenario.duration().toNanos();
        long warmUpNanos = scenario.warmUp().toNanos();

        // All randomness from the scenario seed; fixed split order.
        SplittableRandom root = new SplittableRandom(scenario.seed());
        SplittableRandom mmppRandom = root.split();
        SplittableRandom arrivalRandom = root.split();
        SplittableRandom eventRandom = root.split();

        MmppPath mmpp = MmppPath.generate(scenario.rate().mmpp(), horizonNanos, mmppRandom);
        ArrivalProcess arrivals = new ArrivalProcess(scenario.rate().profile(), mmpp, horizonNanos, arrivalRandom);
        LOG.info("MMPP path: {} segments over {}", mmpp.segmentCount(), scenario.duration());

        EventCodec codec = new EventCodec();
        ReferenceData referenceData = ReferenceData.generate(scenario.referenceDataConfig());
        ExpectedTotals expected = new ExpectedTotals(new EventProcessor(codec, referenceData), partitions);
        EventFactory factory = new EventFactory(scenario, codec, eventRandom);

        BlockingQueue<Chunk> queue = new ArrayBlockingQueue<>(QUEUE_CHUNKS);
        GeneratorMetrics metrics = new GeneratorMetrics(registry, scenario.warmUp());
        // The sink (Kafka producer, topic metadata) is ready before t0, so it does not delay the first events.
        EventSink sink = sinkFactory.apply(metrics);

        // t0 lies startDelay in the future: the event thread fills the queue (and warms up) before the first send.
        long startDelayNanos = config.startDelay().toNanos();
        long t0Nanos = System.nanoTime() + startDelayNanos;
        long t0EpochMicros = epochMicros(Instant.now()) + startDelayNanos / 1_000;
        metrics.registerRunGauges(
                () -> targetRate(arrivals, t0Nanos, horizonNanos),
                () -> mmpp.levelAt(Math.max(0, offsetInRun(t0Nanos, horizonNanos))),
                queue::size);

        RunPlan plan = runPlan(mmpp, t0EpochMicros, t0Nanos, horizonNanos, warmUpNanos);
        plan.write(config.outputDir().resolve(RunFiles.RUN_PLAN));
        LOG.info("Wrote {}: t0={} warm-up end={} planned end={}, {} bursts", RunFiles.RUN_PLAN,
                plan.startEpochMicros(), plan.warmUpEndMicros(), plan.plannedEndMicros(), plan.bursts().size());

        EventSource source = new EventSource(arrivals, factory, codec, expected, t0EpochMicros, horizonNanos,
                partitions, scenario.window(), queue, CHUNK_SIZE);
        Thread sourceThread = Thread.ofPlatform().name("event-builder").daemon().start(source);
        ScheduledExecutorService reporter = Executors.newSingleThreadScheduledExecutor(
                Thread.ofPlatform().name("reporter").daemon().factory());
        reporter.scheduleAtFixedRate(() -> report(metrics, t0Nanos, arrivals, horizonNanos), 1, 1, TimeUnit.SECONDS);

        try (sink) {
            try {
                new OpenLoopScheduler(sink, metrics, config.spinThreshold().toNanos()).run(queue, t0Nanos);
            } finally {
                sourceThread.interrupt(); // no-op if it has finished; unblocks it if the sender failed
                sourceThread.join();
            }
            long sendEnd = System.nanoTime();
            sink.flush();
            LOG.info("All events sent; waited {} ms for the last acknowledgements",
                    (System.nanoTime() - sendEnd) / 1_000_000);
        } finally {
            reporter.shutdownNow();
        }
        if (source.failure() != null) {
            throw new IllegalStateException("Event building failed", source.failure());
        }
        long endEpochMicros = epochMicros(Instant.now());
        RunFiles.writeValidIds(config.outputDir().resolve(RunFiles.VALID_IDS), expected.validIds());
        return report(expected, metrics, t0EpochMicros, endEpochMicros, warmUpNanos);
    }

    private ExpectedReport report(ExpectedTotals expected, GeneratorMetrics metrics, long t0EpochMicros,
                                  long endEpochMicros, long warmUpNanos) {
        long expectedSends = expected.trafficEvents() + expected.flushEvents();
        LagSummary afterWarmUp = metrics.summary(true);
        long lagAtPercentile = metrics.lagPercentileAfterWarmUpMicros(scenario.validity().sendLagPercentile());
        long maxLagMicros = scenario.validity().maxSendLag().toNanos() / 1_000;

        List<String> invalid = new ArrayList<>();
        if (lagAtPercentile > maxLagMicros) {
            invalid.add("send lag p" + scenario.validity().sendLagPercentile() + " after warm-up = "
                    + lagAtPercentile + " us > " + maxLagMicros + " us");
        }
        if (metrics.errorCount() > 0) {
            invalid.add(metrics.errorCount() + " producer errors");
        }
        if (metrics.sentCount() != expectedSends || metrics.ackedCount() != expectedSends) {
            invalid.add("sent " + metrics.sentCount() + " / acked " + metrics.ackedCount() + " of "
                    + expectedSends + " events");
        }
        if (expected.rejectMismatches() > 0) {
            invalid.add(expected.rejectMismatches() + " invalid events rejected for an unintended reason");
        }

        return new ExpectedReport(
                scenario.name(), scenario.seed(), config.rateScale(), config.overrides(), config.topic(), partitions,
                t0EpochMicros, endEpochMicros, t0EpochMicros + warmUpNanos / 1_000,
                expected.firstEventId(), expected.lastEventId(),
                expected.trafficEvents(), metrics.sentCount(), metrics.ackedCount(), metrics.errorCount(),
                expected.validEvents(), expected.rejected(), expected.perType(), expected.totalCostMicros(),
                ExpectedReport.PartitionLoad.of(expected.eventsPerPartition()),
                new ExpectedReport.Flush(ControlEvents.FLUSH_MSISDN, expected.flushFirstEventId(),
                        expected.flushEvents(), expected.flushEventTimeMicros()),
                afterWarmUp, metrics.summary(false), producerConfig,
                invalid.isEmpty(), List.copyOf(invalid));
    }

    private RunPlan runPlan(MmppPath mmpp, long t0EpochMicros, long t0Nanos, long horizonNanos, long warmUpNanos) {
        List<MmppConfig.Level> levels = scenario.rate().mmpp().levels();
        List<RunPlan.Segment> segments = new ArrayList<>();
        for (int i = 0; i < mmpp.segmentCount(); i++) {
            segments.add(new RunPlan.Segment(
                    t0EpochMicros + mmpp.segmentStart(i) / 1_000,
                    t0EpochMicros + Math.min(mmpp.segmentEnd(i), horizonNanos) / 1_000,
                    levels.get(mmpp.level(i)).name(), mmpp.multiplier(i)));
        }
        return new RunPlan(scenario.name(), scenario.seed(), config.rateScale(), config.overrides(), config.topic(),
                partitions, t0EpochMicros, t0Nanos, t0EpochMicros + warmUpNanos / 1_000,
                t0EpochMicros + horizonNanos / 1_000,
                segments);
    }

    private static void report(GeneratorMetrics metrics, long t0Nanos, ArrivalProcess arrivals, long horizonNanos) {
        GeneratorMetrics.Interval i = metrics.tick();
        long offset = offsetInRun(t0Nanos, horizonNanos);
        LOG.info("t={}s target={}/s sent={}/s acked={}/s errors={} lag p50={}us p99={}us max={}us",
                Math.max(0, offset) / 1_000_000_000,
                Math.round(targetRate(arrivals, t0Nanos, horizonNanos)),
                Math.round(i.sent() / i.seconds()), Math.round(i.acked() / i.seconds()), i.errors(),
                i.lag().p50Micros(), i.lag().p99Micros(), i.lag().maxMicros());
    }

    private static double targetRate(ArrivalProcess arrivals, long t0Nanos, long horizonNanos) {
        long offset = offsetInRun(t0Nanos, horizonNanos);
        return offset < 0 ? 0 : arrivals.intensity(offset);
    }

    /** Current offset from t0, clamped to the horizon; negative before t0. */
    private static long offsetInRun(long t0Nanos, long horizonNanos) {
        return Math.min(System.nanoTime() - t0Nanos, horizonNanos - 1);
    }

    static long epochMicros(Instant instant) {
        return instant.getEpochSecond() * 1_000_000 + instant.getNano() / 1_000;
    }
}
