package com.example.mvno.collector;

import com.example.mvno.common.run.RunPlan;
import java.util.ArrayList;
import java.util.List;

/**
 * Recovery time (DESIGN.md 5): from a reference point (end of a burst, an instance restart) until the 1-s p99 latency
 * stays below {@code factor x baseline p99} for {@code hold} consecutive seconds. A second without any received event
 * counts as not recovered (a stalled pipeline has not recovered). The recovery time is the start of the first such
 * stretch minus the reference point (0 if the latency is already low in the first second after it).
 */
final class RecoveryAnalyzer {

    /** One second of the time series, by receive time. */
    record Second(long epochSecond, String level, long count, long p99Micros) {
    }

    /** A reference point; {@code nextLoadChangeMicros} limits the search (the next burst start), or Long.MAX_VALUE. */
    record Reference(String name, long atMicros, long nextLoadChangeMicros) {
    }

    enum Status { RECOVERED, NOT_RECOVERED_BEFORE_NEXT_BURST, NOT_RECOVERED_BY_END, NO_BASELINE }

    record Recovery(String reference, long atMicros, Status status, Long recoveredAtMicros, Long recoveryMillis) {
    }

    record Result(String baselineDefinition, Long baselineP99Micros, long baselineSeconds, double factor,
                  long holdSeconds, Long thresholdMicros, List<Recovery> recoveries) {
    }

    private final CollectorConfig.RecoveryConfig config;

    RecoveryAnalyzer(CollectorConfig.RecoveryConfig config) {
        this.config = config;
    }

    /** Reference points of a run: the end of every burst of the plan, then the given extra marks (restarts). */
    static List<Reference> references(RunPlan plan, List<Reference> marks) {
        List<Reference> refs = new ArrayList<>();
        List<RunPlan.Burst> bursts = plan.bursts();
        for (int i = 0; i < bursts.size(); i++) {
            RunPlan.Burst b = bursts.get(i);
            if (b.endMicros() >= plan.plannedEndMicros()) {
                continue; // still in a burst at the end of the run: nothing to recover from
            }
            long next = i + 1 < bursts.size() ? bursts.get(i + 1).startMicros() : Long.MAX_VALUE;
            refs.add(new Reference("burst-end:" + b.peakLevel() + "x" + b.peakMultiplier(), b.endMicros(), next));
        }
        refs.addAll(marks);
        return refs;
    }

    Result analyze(List<Second> seconds, RunPlan plan, List<Reference> references) {
        long holdSeconds = config.hold().toSeconds();
        Baseline baseline = baseline(seconds, plan);
        if (baseline.p99Micros == null) {
            List<Recovery> none = references.stream()
                    .map(r -> new Recovery(r.name(), r.atMicros(), Status.NO_BASELINE, null, null)).toList();
            return new Result(config.baseline(), null, 0, config.factor(), holdSeconds, null, none);
        }
        long threshold = (long) Math.floor(baseline.p99Micros * config.factor());
        List<Recovery> recoveries = new ArrayList<>();
        for (Reference ref : references) {
            recoveries.add(recover(seconds, ref, threshold, holdSeconds));
        }
        return new Result(config.baseline(), baseline.p99Micros, baseline.seconds, config.factor(), holdSeconds,
                threshold, recoveries);
    }

    private static Recovery recover(List<Second> seconds, Reference ref, long threshold, long holdSeconds) {
        long firstSecond = Math.floorDiv(ref.atMicros() + 999_999, 1_000_000); // first whole second after the reference
        long run = 0;
        long runStart = 0;
        for (Second s : seconds) {
            if (s.epochSecond() < firstSecond) {
                continue;
            }
            if ((s.epochSecond() + 1) * 1_000_000 > ref.nextLoadChangeMicros()) {
                return new Recovery(ref.name(), ref.atMicros(), Status.NOT_RECOVERED_BEFORE_NEXT_BURST, null, null);
            }
            if (s.count() > 0 && s.p99Micros() < threshold) {
                if (run == 0) {
                    runStart = s.epochSecond();
                }
                run++;
                if (run >= holdSeconds) {
                    long at = Math.max(runStart * 1_000_000, ref.atMicros());
                    return new Recovery(ref.name(), ref.atMicros(), Status.RECOVERED, at,
                            (at - ref.atMicros()) / 1_000);
                }
            } else {
                run = 0;
            }
        }
        return new Recovery(ref.name(), ref.atMicros(), Status.NOT_RECOVERED_BY_END, null, null);
    }

    private record Baseline(Long p99Micros, long seconds) {
    }

    private Baseline baseline(List<Second> seconds, RunPlan plan) {
        String definition = config.baseline();
        if (definition.startsWith("fixed:")) {
            return new Baseline(Math.round(Double.parseDouble(definition.substring(6)) * 1_000), 0);
        }
        long until = definition.equals("pre-burst") && !plan.bursts().isEmpty()
                ? plan.bursts().getFirst().startMicros() : Long.MAX_VALUE;
        List<Long> p99s = new ArrayList<>();
        for (Second s : seconds) {
            boolean inWindow = s.epochSecond() * 1_000_000 >= plan.warmUpEndMicros()
                    && (s.epochSecond() + 1) * 1_000_000 <= Math.min(until, plan.plannedEndMicros());
            if (inWindow && s.count() > 0 && s.level().equals(plan.baseLevel())) {
                p99s.add(s.p99Micros());
            }
        }
        if (p99s.isEmpty()) {
            return new Baseline(null, 0);
        }
        p99s.sort(null);
        return new Baseline(p99s.get(p99s.size() / 2), p99s.size());
    }
}
