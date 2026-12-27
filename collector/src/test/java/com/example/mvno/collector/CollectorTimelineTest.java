package com.example.mvno.collector;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.mvno.collector.CollectorReader.Kind;
import com.example.mvno.collector.CollectorReader.Second;
import com.example.mvno.collector.IntervalRow.LagSample;
import com.example.mvno.common.run.RunPlan;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.HdrHistogram.Histogram;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class CollectorTimelineTest {
    @TempDir
    Path dir;

    @Test
    void publishesCombinedMetricsLiveAndDistinguishesUnavailableReaderSamples() throws Exception {
        var plan = new RunPlan("fixture", 1, 1, Map.of(), "cdr-events", 1, 1_000_000, 0,
                1_000_000, 4_000_000, List.of());
        var registry = new SimpleMeterRegistry();
        try (var writer = new ResultWriter(dir, 1_000)) {
            var timeline = new CollectorTimeline(plan, writer, new CollectorMetrics(registry),
                    CollectorConfig.ValidityConfig.DEFAULT, 1);
            var lag = registry.get("collector.records.behind").gauge();
            var skew = registry.get("collector.lag.sample.skew.seconds").gauge();
            timeline.accept(sample(Kind.EVENTS, 1, new LagSample(2_020_000L, 3L)));
            timeline.publish(2_025_000, 0);
            assertThat(lag.value()).isNaN();
            timeline.accept(sample(Kind.AGGREGATES, 1, new LagSample(2_030_000L, 4L)));
            timeline.publish(2_040_000, 1);
            assertThat(timeline.rows).hasSize(1);
            assertThat(timeline.rows.getFirst().rated()).isEqualTo(1);
            assertThat(timeline.rows.getFirst().aggregates()).isEqualTo(1);
            assertThat(lag.value()).isEqualTo(7);
            assertThat(skew.value()).isEqualTo(0.01);
            assertThat(registry.get("collector.flush.events.seen").gauge().value()).isEqualTo(1);

            timeline.accept(sample(Kind.EVENTS, 2, new LagSample(3_020_000L, null)));
            timeline.publish(3_040_000, 1);
            assertThat(timeline.rows).hasSize(1);
            timeline.publish(4_000_000, 1);
            assertThat(lag.value()).isNaN();
            assertThat(skew.value()).isNaN();
            var incomplete = timeline.rows.getLast();
            assertThat(incomplete.ratedLag().status()).isEqualTo("UNKNOWN");
            assertThat(incomplete.aggregateLag().status()).isEqualTo("MISSING");
            assertThat(incomplete.recordsBehind()).isNull();
            assertThat(timeline.validity.result().unavailableSeconds()).isEqualTo(1);
            assertThat(timeline.lagSampling()).isEqualTo(new Summary.LagSampling(1, 1, 1, 10_000L));
        } finally {
            registry.close();
        }
    }

    private static Second sample(Kind kind, long epoch, LagSample lag) {
        return new Second(kind, epoch, lag, 1, kind == Kind.EVENTS ? 1 : 0, 0, 0,
                kind == Kind.AGGREGATES ? 1 : 0, 0, new Histogram(DurationRecorder.MAX_MICROS, 3),
                new Histogram(DurationRecorder.MAX_MICROS, 3));
    }
}
