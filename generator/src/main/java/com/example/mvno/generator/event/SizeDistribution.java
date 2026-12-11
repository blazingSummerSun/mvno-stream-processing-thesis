package com.example.mvno.generator.event;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.util.SplittableRandom;

/** Distribution of the target size of the whole serialized message, in bytes. */
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes({
        @JsonSubTypes.Type(value = SizeDistribution.Fixed.class, name = "fixed"),
        @JsonSubTypes.Type(value = SizeDistribution.Uniform.class, name = "uniform"),
        @JsonSubTypes.Type(value = SizeDistribution.LogNormal.class, name = "lognormal"),
})
public sealed interface SizeDistribution {

    int sample(SplittableRandom random);

    /** Every message has the same size. */
    record Fixed(int size) implements SizeDistribution {
        public Fixed {
            requireSize(size);
        }

        @Override
        public int sample(SplittableRandom random) {
            return size;
        }
    }

    /** Uniform integer size in [min, max]. */
    record Uniform(int min, int max) implements SizeDistribution {
        public Uniform {
            requireRange(min, max);
        }

        @Override
        public int sample(SplittableRandom random) {
            return random.nextInt(min, max + 1);
        }
    }

    /** Log-normal size with the given median and sigma (of the underlying normal), clamped to [min, max]. */
    record LogNormal(double median, double sigma, int min, int max) implements SizeDistribution {
        public LogNormal {
            if (!(median > 0) || !(sigma >= 0)) {
                throw new IllegalArgumentException("lognormal needs median > 0 and sigma >= 0");
            }
            requireRange(min, max);
        }

        @Override
        public int sample(SplittableRandom random) {
            double value = median * Math.exp(sigma * random.nextGaussian());
            return Math.clamp(Math.round(value), min, max);
        }
    }

    private static void requireSize(int size) {
        if (size < 1) {
            throw new IllegalArgumentException("message size must be >= 1");
        }
    }

    private static void requireRange(int min, int max) {
        requireSize(min);
        if (max < min) {
            throw new IllegalArgumentException("message size max must be >= min");
        }
    }
}
