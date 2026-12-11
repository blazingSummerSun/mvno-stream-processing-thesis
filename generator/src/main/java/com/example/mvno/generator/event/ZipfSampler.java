package com.example.mvno.generator.event;

import com.example.mvno.common.model.ControlEvents;
import java.util.Arrays;
import java.util.SplittableRandom;

/**
 * Samples subscriber indexes with Zipf popularity: subscriber index k (1..subscriberCount-1) has probability
 * proportional to {@code k^-exponent}. Index 0 is reserved for flush events and never drawn
 * ({@link ControlEvents#FLUSH_SUBSCRIBER_INDEX}). Exponent 0 = uniform.
 *
 * <p>Exact inverse-CDF sampling over a precomputed table (8 bytes per subscriber) with binary search, O(log n).
 * Immutable and thread-safe.
 */
public final class ZipfSampler {

    private final double[] cdf; // cdf[i] = P(index <= i + 1)

    public ZipfSampler(int subscriberCount, double exponent) {
        if (subscriberCount < 2) {
            throw new IllegalArgumentException("need at least 2 subscribers (index 0 is reserved)");
        }
        if (!(exponent >= 0) || Double.isInfinite(exponent)) {
            throw new IllegalArgumentException("Zipf exponent must be >= 0");
        }
        cdf = new double[subscriberCount - 1];
        double sum = 0;
        for (int i = 0; i < cdf.length; i++) {
            sum += Math.pow(i + 1, -exponent);
            cdf[i] = sum;
        }
        for (int i = 0; i < cdf.length; i++) {
            cdf[i] /= sum;
        }
        cdf[cdf.length - 1] = 1.0;
    }

    /** A subscriber index in 1..subscriberCount-1. */
    public int sample(SplittableRandom random) {
        double u = random.nextDouble();
        int i = Arrays.binarySearch(cdf, u);
        int position = i >= 0 ? i + 1 : -i - 1; // first entry with cdf > u
        return Math.min(position, cdf.length - 1) + 1;
    }

    /** Probability of subscriber index {@code index} (1-based rank). */
    public double probability(int index) {
        return index == 1 ? cdf[0] : cdf[index - 1] - cdf[index - 2];
    }
}
