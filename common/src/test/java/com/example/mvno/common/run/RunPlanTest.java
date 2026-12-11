package com.example.mvno.common.run;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.roaringbitmap.longlong.Roaring64Bitmap;

class RunPlanTest {

    @TempDir
    Path dir;

    private static RunPlan plan(List<RunPlan.Segment> segments, long end) {
        return new RunPlan("s", 1, 1.0, Map.of(), "cdr-events", 12, 0, 0, 10, end, segments);
    }

    private static RunPlan.Segment seg(long start, long end, String level, double multiplier) {
        return new RunPlan.Segment(start, end, level, multiplier);
    }

    @Test
    void burstsSpanConsecutiveNonBaseSegmentsAndReportThePeak() {
        RunPlan plan = plan(List.of(
                seg(0, 100, "normal", 1), seg(100, 130, "burst", 3), seg(130, 150, "spike", 8),
                seg(150, 300, "normal", 1), seg(300, 320, "burst", 3), seg(320, 400, "normal", 1)), 400);
        assertThat(plan.baseLevel()).isEqualTo("normal");
        assertThat(plan.bursts()).containsExactly(
                new RunPlan.Burst(100, 150, "spike", 8), new RunPlan.Burst(300, 320, "burst", 3));
        assertThat(plan.levelAt(140)).isEqualTo("spike");
        assertThat(plan.levelAt(150)).isEqualTo("normal");
        assertThat(plan.levelAt(10_000)).isEqualTo("normal");
    }

    @Test
    void burstStillRunningAtTheEndEndsAtThePlannedEnd() {
        RunPlan plan = plan(List.of(seg(0, 100, "normal", 1), seg(100, 200, "burst", 3)), 200);
        assertThat(plan.bursts()).containsExactly(new RunPlan.Burst(100, 200, "burst", 3));
    }

    @Test
    void runClockIsStartPlusMonotonicElapsed() {
        long t0Nanos = System.nanoTime() - 2_000_000_000L; // t0 was 2 s ago
        RunPlan plan = new RunPlan("s", 1, 1, Map.of(), "t", 1, 1_000_000_000L, t0Nanos, 0, 0, List.of());
        long now = plan.nowMicros();
        assertThat(now - 1_000_000_000L).isBetween(2_000_000L, 2_100_000L);
    }

    @Test
    void jsonRoundTripAndValidIdsRoundTrip() {
        RunPlan plan = new RunPlan("s", 1, 0.1, Map.of("GEN_SEED", "5"), "cdr-events", 12, 0, 123, 10, 400,
                List.of(seg(0, 400, "normal", 1)));
        plan.write(dir.resolve(RunFiles.RUN_PLAN));
        assertThat(RunPlan.read(dir.resolve(RunFiles.RUN_PLAN))).isEqualTo(plan);

        Roaring64Bitmap ids = Roaring64Bitmap.bitmapOf(1, 2, 3, 5, 1_000_000_000_000L);
        RunFiles.writeValidIds(dir.resolve(RunFiles.VALID_IDS), ids);
        assertThat(RunFiles.readValidIds(dir.resolve(RunFiles.VALID_IDS))).isEqualTo(ids);
        assertThat(dir.toFile().list()).containsExactlyInAnyOrder(RunFiles.RUN_PLAN, RunFiles.VALID_IDS); // no temp files
    }
}
