package com.example.mvno.generator.metrics;

import com.example.mvno.common.run.LagSummary;
import com.example.mvno.generator.schedule.PlannedEvent;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.DoubleSupplier;
import java.util.function.IntSupplier;
import org.HdrHistogram.Histogram;
import org.HdrHistogram.SingleWriterRecorder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Generator metrics: Prometheus meters plus exact HdrHistogram send-lag statistics for {@code expected.json}.
 *
 * <p>Threads: {@link #sent} is called by the sender thread only; {@link #acked} / {@link #producerError} by the
 * producer's I/O thread; {@link #tick()} by the 1-s reporter; {@link #summary} after the run.
 */
public final class GeneratorMetrics {

    private static final long HIGHEST_LAG_MICROS = TimeUnit.HOURS.toMicros(1);

    /** One reporter interval (about one second). */
    public record Interval(double seconds, long sent, long acked, long errors, LagSummary lag) {
    }

    private static final Logger LOG = LoggerFactory.getLogger(GeneratorMetrics.class);

    private final MeterRegistry registry;
    private final long warmUpNanos;
    private final LongAdder sentCount = new LongAdder();
    private final LongAdder ackedCount = new LongAdder();
    private final LongAdder errorCount = new LongAdder();
    private final Counter queueUnderruns;
    private final Timer sendLag;
    private final Histogram lagWholeRun = new Histogram(HIGHEST_LAG_MICROS, 3);
    private final Histogram lagAfterWarmUp = new Histogram(HIGHEST_LAG_MICROS, 3);
    private final SingleWriterRecorder lagInterval = new SingleWriterRecorder(HIGHEST_LAG_MICROS, 3);
    private Histogram intervalHistogram;
    private volatile double lastSecondRate;
    private volatile double lastSecondLagMaxSeconds;
    private volatile double lastSecondLagP99Seconds;
    private long lastTickNanos = System.nanoTime();
    private long lastTickSent;
    private long lastTickAcked;
    private long lastTickErrors;

    public GeneratorMetrics(MeterRegistry registry, Duration warmUp) {
        this.registry = registry;
        this.warmUpNanos = warmUp.toNanos();
        FunctionCounter.builder("generator.events.sent", sentCount, LongAdder::doubleValue)
                .description("Events handed to the producer (actual send rate = rate of this counter)")
                .register(registry);
        FunctionCounter.builder("generator.events.acked", ackedCount, LongAdder::doubleValue)
                .description("Events acknowledged by the broker").register(registry);
        Gauge.builder("generator.send.rate", () -> lastSecondRate)
                .description("Events sent in the last reporter interval, events/s").register(registry);
        Gauge.builder("generator.send.lag.max", () -> lastSecondLagMaxSeconds).baseUnit("seconds")
                .description("Max send lag in the last reporter interval").register(registry);
        Gauge.builder("generator.send.lag.p99", () -> lastSecondLagP99Seconds).baseUnit("seconds")
                .description("p99 send lag in the last reporter interval").register(registry);
        this.queueUnderruns = Counter.builder("generator.queue.underruns")
                .description("Times the sender found no built event (event building too slow)").register(registry);
        this.sendLag = Timer.builder("generator.send.lag")
                .description("Actual send time - intended send time")
                .publishPercentileHistogram()
                .minimumExpectedValue(Duration.ofNanos(1_000))
                .maximumExpectedValue(Duration.ofSeconds(30))
                .register(registry);
        FunctionCounter.builder("generator.producer.errors", errorCount, LongAdder::doubleValue)
                .description("Events the producer failed to deliver").register(registry);
    }

    /** Gauges that depend on the run's t0; registered once t0 is fixed. */
    public void registerRunGauges(DoubleSupplier targetRate, IntSupplier mmppLevel, IntSupplier queueDepth) {
        Gauge.builder("generator.target.rate", targetRate::getAsDouble)
                .description("Intended rate lambda(t) = profile x MMPP multiplier, events/s").register(registry);
        Gauge.builder("generator.mmpp.level", mmppLevel::getAsInt)
                .description("Current MMPP level index").register(registry);
        Gauge.builder("generator.queue.depth", queueDepth::getAsInt)
                .description("Chunks built ahead of the schedule").register(registry);
    }

    /** Sender thread: an event was handed to the sink {@code lagNanos} after its intended time. */
    public void sent(PlannedEvent event, long lagNanos) {
        sentCount.increment();
        if (event.control()) {
            return;
        }
        long micros = Math.min(lagNanos / 1_000, HIGHEST_LAG_MICROS);
        sendLag.record(lagNanos, TimeUnit.NANOSECONDS);
        lagWholeRun.recordValue(micros);
        if (event.offsetNanos() >= warmUpNanos) {
            lagAfterWarmUp.recordValue(micros);
        }
        lagInterval.recordValue(micros);
    }

    public void acked() {
        ackedCount.increment();
    }

    public void producerError(Exception e) {
        // Log the first few only: a broker outage would otherwise log once per event.
        if (errorCount.sum() < 10) {
            LOG.warn("Producer error: {}", e.toString());
        }
        errorCount.increment();
    }

    public void queueUnderrun() {
        queueUnderruns.increment();
    }

    /** Reporter thread: closes the current interval, updates the interval gauges and returns its numbers. */
    public synchronized Interval tick() {
        long now = System.nanoTime();
        double seconds = (now - lastTickNanos) / 1e9;
        intervalHistogram = lagInterval.getIntervalHistogram(intervalHistogram);
        LagSummary lag = LagSummary.of(intervalHistogram);
        long sent = sentCount.sum();
        long acked = ackedCount.sum();
        long errors = errorCount.sum();
        Interval interval = new Interval(seconds, sent - lastTickSent, acked - lastTickAcked,
                errors - lastTickErrors, lag);
        lastTickNanos = now;
        lastTickSent = sent;
        lastTickAcked = acked;
        lastTickErrors = errors;
        lastSecondRate = seconds > 0 ? interval.sent() / seconds : 0;
        lastSecondLagMaxSeconds = lag.maxMicros() / 1e6;
        lastSecondLagP99Seconds = lag.p99Micros() / 1e6;
        return interval;
    }

    public long sentCount() {
        return sentCount.sum();
    }

    public long ackedCount() {
        return ackedCount.sum();
    }

    public long errorCount() {
        return errorCount.sum();
    }

    /** Send-lag statistics of the traffic events; call after the sender has finished. */
    public LagSummary summary(boolean afterWarmUpOnly) {
        return LagSummary.of(afterWarmUpOnly ? lagAfterWarmUp : lagWholeRun);
    }

    /** The given send-lag percentile (microseconds) after warm-up; call after the sender has finished. */
    public long lagPercentileAfterWarmUpMicros(double percentile) {
        return lagAfterWarmUp.getTotalCount() == 0 ? 0 : lagAfterWarmUp.getValueAtPercentile(percentile);
    }
}
