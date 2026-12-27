package com.example.mvno.collector;

import com.example.mvno.collector.CollectorReader.Kind;
import com.example.mvno.collector.CollectorReader.Second;
import com.example.mvno.collector.IntervalRow.LagSample;
import com.example.mvno.common.run.RunPlan;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.HdrHistogram.Histogram;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

final class CollectorTimeline {
    private static final Logger LOG = LoggerFactory.getLogger(CollectorTimeline.class);
    private final Map<Long, Second> events = new HashMap<>();
    private final Map<Long, Second> aggregates = new HashMap<>();
    private final RunPlan plan;
    private final ResultWriter writer;
    private final CollectorMetrics metrics;
    final CollectorValidity validity;
    final List<IntervalRow> rows = new ArrayList<>();
    private long nextSecond;
    private long pairedSeconds;
    private long missingSeconds;
    private long unknownSeconds;
    private Long maxSampleSkewMicros;

    CollectorTimeline(RunPlan plan, ResultWriter writer, CollectorMetrics metrics,
                      CollectorConfig.ValidityConfig validityConfig, long firstSecond) {
        this.plan = plan;
        this.writer = writer;
        this.metrics = metrics;
        this.validity = new CollectorValidity(validityConfig);
        this.nextSecond = firstSecond;
    }

    void accept(Second sample) {
        if (sample.epochSecond() >= nextSecond) {
            (sample.kind() == Kind.EVENTS ? events : aggregates).put(sample.epochSecond(), sample);
        }
    }

    void publish(long nowMicros, long flushSeen) {
        long currentSecond = Math.floorDiv(nowMicros, 1_000_000);
        // Give each reader the next second to publish the closed bucket before marking its sample missing.
        while (nextSecond < currentSecond &&
                (events.containsKey(nextSecond) && aggregates.containsKey(nextSecond) || nextSecond < currentSecond - 1)) {
            publishSecond(flushSeen);
        }
    }

    void finish(long stopMicros, long flushSeen) {
        long lastSecond = Math.floorDiv(stopMicros, 1_000_000);
        while (nextSecond <= lastSecond) {
            publishSecond(flushSeen);
        }
    }

    private void publishSecond(long flushSeen) {
        long epoch = nextSecond++;
        Second event = events.remove(epoch);
        Second aggregate = aggregates.remove(epoch);
        LagSample eventLag = event == null ? LagSample.MISSING : event.lag();
        LagSample aggregateLag = aggregate == null ? LagSample.MISSING : aggregate.lag();
        boolean warmUp = epoch * 1_000_000 < plan.warmUpEndMicros();

        boolean countsKnown = event != null && aggregate != null;
        long received = countsKnown ? event.received() + aggregate.received() : -1;
        Long behind = null;
        CollectorValidity.Sample health = null;
        if (eventLag.recordsBehind() != null && aggregateLag.recordsBehind() != null) {
            behind = eventLag.recordsBehind() + aggregateLag.recordsBehind();
            health = validity.sample(epoch, received, behind, !warmUp);
        } else {
            validity.sampleUnavailable(received, !warmUp);
        }

        Histogram latency = event == null ? emptyHistogram() : event.latency();
        Histogram appendAge = event == null ? emptyHistogram() : event.appendAge();
        if (aggregate != null) {
            appendAge.add(aggregate.appendAge());
        }
        writer.interval(epoch, latency);
        var row = new IntervalRow(epoch, epoch - Math.floorDiv(plan.startEpochMicros(), 1_000_000),
                plan.levelAt(epoch * 1_000_000), warmUp,
                event == null ? 0 : event.rated(), event == null ? 0 : event.duplicates(),
                event == null ? 0 : event.deadLetters(), aggregate == null ? 0 : aggregate.aggregates(),
                IntervalRow.percentile(latency, 50), IntervalRow.percentile(latency, 90),
                IntervalRow.percentile(latency, 99), IntervalRow.percentile(latency, 99.9), latency.getMaxValue(),
                behind, health == null || health.behindSeconds() == null ? null : health.behindSeconds() * 1_000,
                Math.max(event == null ? 0 : event.batchMaxMicros(), aggregate == null ? 0 : aggregate.batchMaxMicros()),
                IntervalRow.percentile(appendAge, 99), appendAge.getMaxValue(), health != null && health.violation(),
                eventLag, aggregateLag);
        rows.add(row);
        metrics.update(row, flushSeen);

        Long skew = row.lagSampleSkewMicros();
        if (skew == null) {
            missingSeconds++;
        } else {
            pairedSeconds++;
            maxSampleSkewMicros = maxSampleSkewMicros == null ? skew : Math.max(maxSampleSkewMicros, skew);
        }
        if ("UNKNOWN".equals(eventLag.status()) || "UNKNOWN".equals(aggregateLag.status())) {
            unknownSeconds++;
        }
        if (epoch % 5 == 0 || row.collectorViolation()) {
            LOG.info("t={}s {} rated={}/s dup={} dl={} agg={} latency p50={}us p99={}us max={}us behind={} batchMax={}us{}",
                    row.tSecond(), row.level(), row.rated(), row.duplicates(), row.deadLetters(), row.aggregates(),
                    row.p50Micros(), row.p99Micros(), row.maxMicros(), row.recordsBehind(), row.batchMaxMicros(),
                    row.collectorViolation() ? " COLLECTOR BEHIND" : "");
        }
    }

    Summary.LagSampling lagSampling() {
        return new Summary.LagSampling(pairedSeconds, missingSeconds, unknownSeconds, maxSampleSkewMicros);
    }

    private static Histogram emptyHistogram() {
        return new Histogram(DurationRecorder.MAX_MICROS, 3);
    }
}
