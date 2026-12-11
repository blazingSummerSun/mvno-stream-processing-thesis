package com.example.mvno.generator.rate;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.SplittableRandom;

/**
 * The level path of an MMPP over a whole run, computed once up front from its own random stream, so that the
 * burst pattern is reproducible and independent of every other random choice. Immutable.
 *
 * <p>Segment k is the interval [start(k), start(k+1)) in which the chain stays in {@code level(k)}.
 */
public final class MmppPath {

    private final MmppConfig config;
    private final long[] segmentStarts;
    private final int[] segmentLevels;
    private final long horizonNanos;

    private MmppPath(MmppConfig config, long[] segmentStarts, int[] segmentLevels, long horizonNanos) {
        this.config = config;
        this.segmentStarts = segmentStarts;
        this.segmentLevels = segmentLevels;
        this.horizonNanos = horizonNanos;
    }

    public static MmppPath generate(MmppConfig config, long horizonNanos, SplittableRandom random) {
        List<Long> starts = new ArrayList<>();
        List<Integer> levels = new ArrayList<>();
        double t = 0;
        int level = 0;
        while (t < horizonNanos) {
            starts.add((long) t);
            levels.add(level);
            double exitRate = config.exitRate(level);
            if (exitRate == 0) {
                break; // absorbing level: stays until the end of the run
            }
            t += exponential(random, exitRate) * 1e9;
            level = nextLevel(config, level, exitRate, random);
        }
        return new MmppPath(config,
                starts.stream().mapToLong(Long::longValue).toArray(),
                levels.stream().mapToInt(Integer::intValue).toArray(),
                horizonNanos);
    }

    /** Index of the segment that contains {@code offsetNanos} (offsets beyond the horizon map to the last one). */
    public int segmentAt(long offsetNanos) {
        int i = Arrays.binarySearch(segmentStarts, offsetNanos);
        return i >= 0 ? i : -i - 2;
    }

    public int segmentCount() {
        return segmentStarts.length;
    }

    public long segmentStart(int segment) {
        return segmentStarts[segment];
    }

    /** Exclusive end of a segment; the last segment ends at the horizon. */
    public long segmentEnd(int segment) {
        return segment + 1 < segmentStarts.length ? segmentStarts[segment + 1] : horizonNanos;
    }

    public int level(int segment) {
        return segmentLevels[segment];
    }

    public double multiplier(int segment) {
        return config.levels().get(segmentLevels[segment]).multiplier();
    }

    public int levelAt(long offsetNanos) {
        return level(segmentAt(offsetNanos));
    }

    public double multiplierAt(long offsetNanos) {
        return multiplier(segmentAt(offsetNanos));
    }

    public MmppConfig config() {
        return config;
    }

    public long horizonNanos() {
        return horizonNanos;
    }

    private static int nextLevel(MmppConfig config, int from, double exitRate, SplittableRandom random) {
        double u = random.nextDouble() * exitRate;
        int last = from;
        for (int to = 0; to < config.levelCount(); to++) {
            double q = config.rate(from, to);
            if (q > 0) {
                last = to;
                u -= q;
                if (u < 0) {
                    return to;
                }
            }
        }
        return last; // rounding at the upper end
    }

    /** Exponentially distributed value with the given rate (mean 1/rate). */
    static double exponential(SplittableRandom random, double rate) {
        return -Math.log(1.0 - random.nextDouble()) / rate;
    }
}
