package com.example.mvno.collector;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.mvno.collector.RecoveryAnalyzer.Second;
import com.example.mvno.collector.RecoveryAnalyzer.Status;
import com.example.mvno.common.run.RunPlan;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.LongUnaryOperator;
import org.junit.jupiter.api.Test;

class RecoveryAnalyzerTest {

    private static final long S = 1_000_000;
    // seconds 0-9 warm-up, 10-39 normal, 40-59 burst, 60-119 normal; second 1000 = epoch second 1000
    private static final long BASE = 1000;

    private static RunPlan plan(List<RunPlan.Segment> segments) {
        return new RunPlan("s", 1, 1, Map.of(), "cdr-events", 12, BASE * S, 0, (BASE + 10) * S, (BASE + 120) * S,
                segments);
    }

    private static final RunPlan ONE_BURST = plan(List.of(
            new RunPlan.Segment(BASE * S, (BASE + 40) * S, "normal", 1),
            new RunPlan.Segment((BASE + 40) * S, (BASE + 60) * S, "burst", 3),
            new RunPlan.Segment((BASE + 60) * S, (BASE + 120) * S, "normal", 1)));

    /** p99 in ms per second 0..119 from a function. */
    private static List<Second> series(RunPlan plan, LongUnaryOperator p99Millis) {
        List<Second> seconds = new ArrayList<>();
        for (long t = 0; t < 120; t++) {
            long p99 = p99Millis.applyAsLong(t);
            seconds.add(new Second(BASE + t, plan.levelAt((BASE + t) * S), p99 < 0 ? 0 : 100, Math.max(p99, 0) * 1000));
        }
        return seconds;
    }

    private static RecoveryAnalyzer analyzer() {
        return new RecoveryAnalyzer(CollectorConfig.RecoveryConfig.DEFAULT);
    }

    @Test
    void recoversWhenP99StaysBelowThresholdForTheHoldTime() {
        // baseline 10 ms; high during the burst and for 25 s after it; then 11 ms (< 12 ms)
        List<Second> s = series(ONE_BURST, t -> t < 40 ? 10 : t < 85 ? 500 : 11);
        RecoveryAnalyzer.Result r = analyzer().analyze(s, ONE_BURST,
                RecoveryAnalyzer.references(ONE_BURST, List.of()));
        assertThat(r.baselineP99Micros()).isEqualTo(10_000);
        assertThat(r.baselineSeconds()).isEqualTo(30);
        assertThat(r.thresholdMicros()).isEqualTo(12_000);
        assertThat(r.recoveries()).hasSize(1);
        RecoveryAnalyzer.Recovery rec = r.recoveries().getFirst();
        assertThat(rec.status()).isEqualTo(Status.RECOVERED);
        assertThat(rec.recoveryMillis()).isEqualTo(25_000);
    }

    @Test
    void aShortDipDoesNotCountAndAnEmptySecondBreaksTheStretch() {
        // after the burst: 5 good seconds, 1 bad, then 3 good, 1 empty (-1), then good for good
        List<Second> s = series(ONE_BURST, t -> {
            if (t < 40) return 10;
            if (t < 60) return 500;
            if (t < 65) return 10;
            if (t == 65) return 300;
            if (t < 69) return 10;
            if (t == 69) return -1;
            return 10;
        });
        RecoveryAnalyzer.Recovery rec = analyzer().analyze(s, ONE_BURST,
                RecoveryAnalyzer.references(ONE_BURST, List.of())).recoveries().getFirst();
        assertThat(rec.status()).isEqualTo(Status.RECOVERED);
        assertThat(rec.recoveryMillis()).isEqualTo(10_000); // stretch starts at second 70
    }

    @Test
    void alreadyLowAfterTheBurstGivesZero() {
        List<Second> s = series(ONE_BURST, t -> 10);
        RecoveryAnalyzer.Recovery rec = analyzer().analyze(s, ONE_BURST,
                RecoveryAnalyzer.references(ONE_BURST, List.of())).recoveries().getFirst();
        assertThat(rec.recoveryMillis()).isZero();
    }

    @Test
    void neverRecoversByTheEnd() {
        List<Second> s = series(ONE_BURST, t -> t < 40 ? 10 : 400);
        RecoveryAnalyzer.Recovery rec = analyzer().analyze(s, ONE_BURST,
                RecoveryAnalyzer.references(ONE_BURST, List.of())).recoveries().getFirst();
        assertThat(rec.status()).isEqualTo(Status.NOT_RECOVERED_BY_END);
        assertThat(rec.recoveryMillis()).isNull();
    }

    @Test
    void nextBurstBeforeRecovery() {
        RunPlan two = plan(List.of(
                new RunPlan.Segment(BASE * S, (BASE + 40) * S, "normal", 1),
                new RunPlan.Segment((BASE + 40) * S, (BASE + 50) * S, "burst", 3),
                new RunPlan.Segment((BASE + 50) * S, (BASE + 55) * S, "normal", 1),
                new RunPlan.Segment((BASE + 55) * S, (BASE + 70) * S, "spike", 8),
                new RunPlan.Segment((BASE + 70) * S, (BASE + 120) * S, "normal", 1)));
        List<Second> s = series(two, t -> t < 40 ? 10 : t < 80 ? 400 : 10);
        RecoveryAnalyzer.Result r = analyzer().analyze(s, two, RecoveryAnalyzer.references(two, List.of()));
        assertThat(r.recoveries()).extracting(RecoveryAnalyzer.Recovery::status)
                .containsExactly(Status.NOT_RECOVERED_BEFORE_NEXT_BURST, Status.RECOVERED);
        assertThat(r.recoveries().get(1).recoveryMillis()).isEqualTo(10_000);
        assertThat(r.recoveries().get(1).reference()).isEqualTo("burst-end:spikex8.0");
    }

    @Test
    void extraMarksFixedAndBaseLevelBaselines() {
        List<Second> s = series(ONE_BURST, t -> t < 40 ? 10 : t < 60 ? 500 : t < 90 ? 20 : 10);
        RecoveryAnalyzer.Reference restart = new RecoveryAnalyzer.Reference("restart", (BASE + 70) * S, Long.MAX_VALUE);
        RecoveryAnalyzer fixed = new RecoveryAnalyzer(
                new CollectorConfig.RecoveryConfig(1.2, Duration.ofSeconds(10), "fixed:20"));
        RecoveryAnalyzer.Result r = fixed.analyze(s, ONE_BURST, RecoveryAnalyzer.references(ONE_BURST, List.of(restart)));
        assertThat(r.baselineP99Micros()).isEqualTo(20_000);
        assertThat(r.recoveries()).extracting(RecoveryAnalyzer.Recovery::recoveryMillis).containsExactly(0L, 0L);

        RecoveryAnalyzer baseLevel = new RecoveryAnalyzer(
                new CollectorConfig.RecoveryConfig(1.2, Duration.ofSeconds(10), "base-level"));
        // base-level seconds after warm-up: 30 x 10 ms, 30 x 20 ms, 30 x 10 ms -> median 10 ms
        assertThat(baseLevel.analyze(s, ONE_BURST, List.of()).baselineP99Micros()).isEqualTo(10_000);
    }

    @Test
    void noBaselineWithoutBaseLevelSeconds() {
        List<Second> s = series(ONE_BURST, t -> -1);
        RecoveryAnalyzer.Result r = analyzer().analyze(s, ONE_BURST, RecoveryAnalyzer.references(ONE_BURST, List.of()));
        assertThat(r.baselineP99Micros()).isNull();
        assertThat(r.recoveries().getFirst().status()).isEqualTo(Status.NO_BASELINE);
    }
}
