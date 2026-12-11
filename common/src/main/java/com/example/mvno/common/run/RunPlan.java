package com.example.mvno.common.run;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * What the generator is going to do, written as {@code run-plan.json} before t0. The collector needs it while the run
 * is in progress: the run clock (below), the warm-up end (to exclude warm-up from the latency histogram) and the MMPP
 * level path (burst ends for the recovery time). All times are epoch microseconds on the run clock.
 *
 * <p><b>Run clock.</b> The generator stamps {@code scheduledSendTime = startEpochMicros + offset}, and it sends on the
 * monotonic clock ({@code System.nanoTime()}). The collector therefore reads receive times on the same timeline:
 * {@code startEpochMicros + (System.nanoTime() - startMonotonicNanos) / 1000}. This needs one shared monotonic clock
 * (processes on one kernel: containers of one Docker VM, or one host), but it is immune to corrections of the wall
 * clock during a run: in the Docker Desktop VM the wall clock is stepped back by ~2 ms every 15-30 s (DESIGN.md 4.4),
 * which made latencies of a few milliseconds negative.
 *
 * @param overrides        run settings that differ from the scenario file (see {@link ExpectedReport#overrides()})
 * @param startMonotonicNanos t0 as a {@code System.nanoTime()} value of the generator
 * @param plannedEndMicros t0 + scenario duration (the last traffic event is scheduled before it)
 * @param segments         the MMPP level path; the first segment is in the base level
 */
public record RunPlan(
        String scenario,
        long seed,
        double rateScale,
        Map<String, String> overrides,
        String topic,
        int partitions,
        long startEpochMicros,
        long startMonotonicNanos,
        long warmUpEndMicros,
        long plannedEndMicros,
        List<Segment> segments) {

    /** One MMPP segment [startMicros, endMicros) in one level. */
    public record Segment(long startMicros, long endMicros, String level, double multiplier) {
    }

    /** A burst: consecutive segments outside the base level, from leaving the base level until returning to it. */
    public record Burst(long startMicros, long endMicros, String peakLevel, double peakMultiplier) {
    }

    public RunPlan {
        overrides = overrides == null ? Map.of() : Map.copyOf(overrides);
        segments = List.copyOf(segments);
    }

    /** Level of the first segment (the MMPP starts in its first level). */
    public String baseLevel() {
        return segments.isEmpty() ? "" : segments.getFirst().level();
    }

    /** Level at {@code epochMicros} (the base level outside the planned run). */
    public String levelAt(long epochMicros) {
        for (Segment s : segments) {
            if (epochMicros >= s.startMicros() && epochMicros < s.endMicros()) {
                return s.level();
            }
        }
        return baseLevel();
    }

    /** All bursts. A burst still in progress at the end of the run ends at {@link #plannedEndMicros()}. */
    public List<Burst> bursts() {
        List<Burst> bursts = new ArrayList<>();
        String base = baseLevel();
        Segment first = null;
        Segment peak = null;
        for (Segment s : segments) {
            if (s.level().equals(base)) {
                if (first != null) {
                    bursts.add(new Burst(first.startMicros(), s.startMicros(), peak.level(), peak.multiplier()));
                    first = null;
                }
            } else {
                if (first == null) {
                    first = s;
                    peak = s;
                } else if (s.multiplier() > peak.multiplier()) {
                    peak = s;
                }
            }
        }
        if (first != null) {
            bursts.add(new Burst(first.startMicros(), plannedEndMicros, peak.level(), peak.multiplier()));
        }
        return bursts;
    }

    /** Now on the run clock (epoch microseconds), for a process on the same kernel as the generator. */
    public long nowMicros() {
        return startEpochMicros + Math.floorDiv(System.nanoTime() - startMonotonicNanos, 1_000);
    }

    public void write(Path file) {
        RunFiles.writeJson(file, this);
    }

    public static RunPlan read(Path file) {
        return RunFiles.readJson(file, RunPlan.class);
    }
}
