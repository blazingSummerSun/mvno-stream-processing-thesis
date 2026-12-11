package com.example.mvno.generator;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.mvno.common.codec.EventCodec;
import com.example.mvno.common.model.ControlEvents;
import com.example.mvno.common.model.RejectReason;
import com.example.mvno.common.model.TrafficEvent;
import com.example.mvno.common.run.ExpectedReport;
import com.example.mvno.common.run.RunFiles;
import com.example.mvno.common.run.RunPlan;
import com.example.mvno.generator.scenario.Scenario;
import com.example.mvno.generator.schedule.Partitioning;
import com.example.mvno.generator.schedule.RecordingSink;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.roaringbitmap.longlong.Roaring64Bitmap;
import org.junit.jupiter.api.io.TempDir;

/** A whole run against an in-memory sink. */
class GeneratorTest {

    @TempDir
    Path dir;

    @Test
    void runProducesScheduledEventsFlushEventsAndConsistentReport() throws Exception {
        Scenario scenario = TestScenarios.constant(5000, "PT2S", 0.02);
        GeneratorConfig config = new GeneratorConfig(Path.of("unused.yaml"), "unused", "cdr-events", 0, dir, 1.0,
                Duration.ofNanos(100_000), Duration.ofMillis(500), "kafka");
        RecordingSink[] holder = new RecordingSink[1];
        ExpectedReport report = new Generator(scenario, config, 12, Map.of())
                .run(new SimpleMeterRegistry(), metrics -> holder[0] = new RecordingSink(metrics));
        RecordingSink sink = holder[0];

        assertThat(report.valid()).as(report.invalidReasons().toString()).isTrue();
        assertThat((double) report.eventsPlanned()).isBetween(9_400.0, 10_600.0);
        assertThat(sink.sent).hasSize((int) report.eventsPlanned() + 12);
        assertThat(report.eventsSent()).isEqualTo(report.eventsPlanned() + 12);
        long rejected = report.rejected().values().stream().mapToLong(Long::longValue).sum();
        assertThat(report.validEvents() + rejected).isEqualTo(report.eventsPlanned());
        assertThat(report.rejected().get(RejectReason.UNKNOWN_SUBSCRIBER)).isPositive();
        assertThat(report.firstEventId()).isEqualTo(1);
        assertThat(report.lastEventId()).isEqualTo(report.eventsPlanned());
        assertThat(report.flush().count()).isEqualTo(12);
        assertThat(report.flush().firstEventId()).isEqualTo(report.lastEventId() + 1);
        assertThat(report.partitionLoad().shares()).hasSize(12);
        assertThat(report.partitionLoad().maxToMean()).isBetween(1.0, 1.3);

        EventCodec codec = new EventCodec();
        long maxEventTime = 0;
        int flush = 0;
        for (RecordingSink.Sent s : sink.sent) {
            if (s.event().control()) {
                TrafficEvent f = codec.decodeTrafficEvent(s.event().value());
                assertThat(ControlEvents.isFlush(f.msisdn())).isTrue();
                assertThat(s.event().partition()).isEqualTo(flush++);
                assertThat(f.eventTime()).isGreaterThan(maxEventTime + 5_000_000); // beyond allowed lateness
                continue;
            }
            // key-based partition and record timestamp = event time in ms
            assertThat(s.event().partition()).isEqualTo(Partitioning.partitionOf(s.event().key(), 12));
            String key = new String(s.event().key(), StandardCharsets.US_ASCII);
            if (s.event().value()[s.event().value().length - 1] == '}') { // skip truncated (malformed) payloads
                TrafficEvent e = codec.decodeTrafficEvent(s.event().value());
                assertThat(key).isEqualTo(e.msisdn());
                assertThat(s.event().timestampMs()).isEqualTo(e.eventTime() / 1_000);
                assertThat(e.scheduledSendTime()).isEqualTo(report.startEpochMicros() + s.event().offsetNanos() / 1_000);
                maxEventTime = Math.max(maxEventTime, e.eventTime());
            }
        }
        assertThat(flush).isEqualTo(12);

        report.write(dir.resolve("expected.json"));
        assertThat(ExpectedReport.read(dir.resolve("expected.json"))).isEqualTo(report);
        assertThat(report.overrides()).isEmpty();

        // run plan (written before t0) and exact valid ids
        RunPlan plan = RunPlan.read(dir.resolve(RunFiles.RUN_PLAN));
        assertThat(plan.startEpochMicros()).isEqualTo(report.startEpochMicros());
        assertThat(plan.warmUpEndMicros()).isEqualTo(report.warmUpEndMicros());
        assertThat(plan.plannedEndMicros()).isEqualTo(report.startEpochMicros() + 2_000_000);
        assertThat(plan.partitions()).isEqualTo(12);
        assertThat(plan.startMonotonicNanos()).isNotZero();
        assertThat(plan.segments()).hasSize(1);
        assertThat(plan.bursts()).isEmpty();
        Roaring64Bitmap ids = RunFiles.readValidIds(dir.resolve(RunFiles.VALID_IDS));
        assertThat(ids.getLongCardinality()).isEqualTo(report.validEvents());
        assertThat(ids.first()).isGreaterThanOrEqualTo(report.firstEventId());
        assertThat(ids.last()).isLessThanOrEqualTo(report.lastEventId());

        // the volume estimate counts exactly the events of the run
        assertThat(VolumeEstimate.of(scenario).events()).isEqualTo(report.eventsPlanned());
    }

    @Test
    void overridesAreAppliedAndRecordedInRunPlanAndReport() throws Exception {
        Scenario scenario = TestScenarios.constant(1000, "PT10S", 0.0);
        GeneratorConfig config = GeneratorConfig.fromEnv(Map.of(
                "GEN_SCENARIO", "x.yaml", "GEN_OUTPUT_DIR", dir.toString(), "GEN_RATE_SCALE", "2",
                "GEN_DURATION", "PT1S", "GEN_WARMUP", "PT0.5S", "GEN_SEED", "77", "GEN_START_DELAY_MS", "300"),
                new String[0]);
        Scenario applied = config.apply(scenario);
        assertThat(applied.duration()).isEqualTo(Duration.ofSeconds(1));
        assertThat(applied.warmUp()).isEqualTo(Duration.ofMillis(500));
        assertThat(applied.seed()).isEqualTo(77);
        Map<String, String> expectedOverrides = Map.of("GEN_RATE_SCALE", "2.0", "GEN_DURATION", "PT1S",
                "GEN_WARMUP", "PT0.5S", "GEN_SEED", "77");
        assertThat(config.overrides()).isEqualTo(expectedOverrides);

        ExpectedReport report = new Generator(applied, config, 12, Map.of())
                .run(new SimpleMeterRegistry(), RecordingSink::new);
        assertThat(report.overrides()).isEqualTo(expectedOverrides);
        assertThat(report.seed()).isEqualTo(77);
        assertThat((double) report.eventsPlanned()).isBetween(1_700.0, 2_300.0); // 2000/s for 1 s
        assertThat(RunPlan.read(dir.resolve(RunFiles.RUN_PLAN)).overrides()).isEqualTo(expectedOverrides);
    }

    @Test
    void noOverridesForAMeasurementRun() {
        GeneratorConfig config = GeneratorConfig.fromEnv(Map.of("GEN_SCENARIO", "x.yaml", "GEN_RATE_SCALE", "1.0"),
                new String[0]);
        assertThat(config.overrides()).isEmpty();
    }
}
