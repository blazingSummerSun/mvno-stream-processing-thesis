package com.example.mvno.generator.rate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import org.junit.jupiter.api.Test;

/** Statistical checks with a fixed seed: the path follows the configured continuous-time Markov chain. */
class MmppPathTest {

    private static final long SECOND = 1_000_000_000L;

    @Test
    void timeShareMatchesStationaryDistributionAndHoldingTimesMatchExitRates() {
        // normal -> burst at 0.5/s (mean 2 s in normal), burst -> normal at 2/s (mean 0.5 s in burst)
        // stationary: pi(normal) = 2 / 2.5 = 0.8, pi(burst) = 0.2
        MmppConfig config = new MmppConfig(
                List.of(new MmppConfig.Level("normal", 1), new MmppConfig.Level("burst", 5)),
                Map.of("normal", Map.of("burst", 0.5), "burst", Map.of("normal", 2.0)));
        long horizon = 20_000 * SECOND;
        MmppPath path = MmppPath.generate(config, horizon, new SplittableRandom(1));

        double[] time = new double[2];
        int[] visits = new int[2];
        for (int s = 0; s < path.segmentCount(); s++) {
            time[path.level(s)] += path.segmentEnd(s) - path.segmentStart(s);
            visits[path.level(s)]++;
        }
        assertThat(path.level(0)).isZero();
        assertThat(time[0] / horizon).isCloseTo(0.8, within(0.01));
        assertThat(time[1] / horizon).isCloseTo(0.2, within(0.01));
        assertThat(time[0] / visits[0] / SECOND).isCloseTo(2.0, within(0.1));
        assertThat(time[1] / visits[1] / SECOND).isCloseTo(0.5, within(0.025));
        for (int s = 1; s < path.segmentCount(); s++) {
            assertThat(path.level(s)).isNotEqualTo(path.level(s - 1)); // a segment always ends with a jump
        }
    }

    @Test
    void nextLevelIsChosenInProportionToTransitionRates() {
        MmppConfig config = new MmppConfig(
                List.of(new MmppConfig.Level("a", 1), new MmppConfig.Level("b", 2), new MmppConfig.Level("c", 3)),
                Map.of("a", Map.of("b", 1.0, "c", 3.0), "b", Map.of("a", 10.0), "c", Map.of("a", 10.0)));
        MmppPath path = MmppPath.generate(config, 20_000 * SECOND, new SplittableRandom(2));
        int toB = 0;
        int toC = 0;
        for (int s = 1; s < path.segmentCount(); s++) {
            if (path.level(s - 1) == 0) {
                if (path.level(s) == 1) {
                    toB++;
                } else {
                    toC++;
                }
            }
        }
        assertThat((double) toC / (toB + toC)).isCloseTo(0.75, within(0.02));
    }

    @Test
    void lookupBySegmentAndOffset() {
        MmppConfig config = new MmppConfig(
                List.of(new MmppConfig.Level("normal", 1), new MmppConfig.Level("burst", 4)),
                Map.of("normal", Map.of("burst", 1.0), "burst", Map.of("normal", 1.0)));
        MmppPath path = MmppPath.generate(config, 100 * SECOND, new SplittableRandom(3));
        for (int s = 0; s < path.segmentCount(); s++) {
            assertThat(path.segmentAt(path.segmentStart(s))).isEqualTo(s);
            assertThat(path.segmentAt(path.segmentEnd(s) - 1)).isEqualTo(s);
            assertThat(path.multiplierAt(path.segmentStart(s))).isEqualTo(path.level(s) == 0 ? 1.0 : 4.0);
        }
        assertThat(path.segmentEnd(path.segmentCount() - 1)).isEqualTo(100 * SECOND);
    }

    @Test
    void sameSeedSamePath() {
        MmppConfig config = new MmppConfig(
                List.of(new MmppConfig.Level("normal", 1), new MmppConfig.Level("burst", 4)),
                Map.of("normal", Map.of("burst", 0.1), "burst", Map.of("normal", 0.5)));
        MmppPath a = MmppPath.generate(config, 1000 * SECOND, new SplittableRandom(4));
        MmppPath b = MmppPath.generate(config, 1000 * SECOND, new SplittableRandom(4));
        assertThat(a.segmentCount()).isEqualTo(b.segmentCount());
        for (int s = 0; s < a.segmentCount(); s++) {
            assertThat(a.segmentStart(s)).isEqualTo(b.segmentStart(s));
        }
    }

    @Test
    void singleLevelIsOneSegment() {
        MmppPath path = MmppPath.generate(MmppConfig.NONE, 10 * SECOND, new SplittableRandom(5));
        assertThat(path.segmentCount()).isEqualTo(1);
        assertThat(path.multiplierAt(5 * SECOND)).isEqualTo(1.0);
    }
}
