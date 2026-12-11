package com.example.mvno.generator;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.mvno.common.codec.EventCodec;
import com.example.mvno.common.model.ControlEvents;
import com.example.mvno.common.model.RejectReason;
import com.example.mvno.common.model.TrafficEvent;
import com.example.mvno.generator.expected.ExpectedReport;
import com.example.mvno.generator.scenario.Scenario;
import com.example.mvno.generator.schedule.Partitioning;
import com.example.mvno.generator.schedule.RecordingSink;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;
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
    }
}
