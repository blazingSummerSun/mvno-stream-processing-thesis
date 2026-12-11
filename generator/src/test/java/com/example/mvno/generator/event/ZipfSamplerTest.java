package com.example.mvno.generator.event;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

import java.util.SplittableRandom;
import org.junit.jupiter.api.Test;

/** Statistical checks with a fixed seed. */
class ZipfSamplerTest {

    @Test
    void topRanksFollowZipfLaw() {
        int subscribers = 1_000_000;
        double exponent = 0.6;
        ZipfSampler zipf = new ZipfSampler(subscribers, exponent);
        int samples = 2_000_000;
        int[] counts = new int[11];
        SplittableRandom random = new SplittableRandom(1);
        for (int i = 0; i < samples; i++) {
            int index = zipf.sample(random);
            assertThat(index).isBetween(1, subscribers - 1);
            if (index <= 10) {
                counts[index]++;
            }
        }
        double harmonic = 0;
        for (int k = 1; k < subscribers; k++) {
            harmonic += Math.pow(k, -exponent);
        }
        for (int k = 1; k <= 10; k++) {
            double p = Math.pow(k, -exponent) / harmonic;
            assertThat(zipf.probability(k)).isCloseTo(p, within(p * 1e-9));
            double expected = p * samples;
            assertThat((double) counts[k]).isCloseTo(expected, within(4 * Math.sqrt(expected)));
        }
    }

    @Test
    void exponentZeroIsUniformAndIndexZeroIsNeverDrawn() {
        ZipfSampler zipf = new ZipfSampler(5, 0);  // indexes 1..4
        int[] counts = new int[5];
        SplittableRandom random = new SplittableRandom(2);
        int samples = 400_000;
        for (int i = 0; i < samples; i++) {
            counts[zipf.sample(random)]++;
        }
        assertThat(counts[0]).isZero();
        for (int k = 1; k <= 4; k++) {
            assertThat((double) counts[k]).isCloseTo(samples / 4.0, within(4 * Math.sqrt(samples / 4.0)));
        }
    }

    @Test
    void topSubscriberShareWithDefaultExponent() {
        // documents the reason for exponent 0.6: with 1.0 the top subscriber alone gets ~7 % of all events, with 0.6 ~0.16 %
        assertThat(new ZipfSampler(1_000_000, 1.0).probability(1)).isCloseTo(0.069, within(0.002));
        assertThat(new ZipfSampler(1_000_000, 0.6).probability(1)).isCloseTo(0.0016, within(0.0001));
    }
}
