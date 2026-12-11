package com.example.mvno.generator.rate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import org.junit.jupiter.api.Test;

/** Statistical checks with fixed seeds; tolerances are about 4 standard deviations. */
class ArrivalProcessTest {

    private static final long SECOND = 1_000_000_000L;

    @Test
    void constantRateIsPoissonWithExponentialGaps() {
        double rate = 10_000;
        long horizon = 100 * SECOND;
        MmppPath mmpp = MmppPath.generate(MmppConfig.NONE, horizon, new SplittableRandom(1));
        ArrivalProcess arrivals = new ArrivalProcess(new RateProfile.Constant(rate), mmpp, horizon,
                new SplittableRandom(2));

        long count = 0;
        long previous = 0;
        double sumGap = 0;
        double sumGapSquared = 0;
        for (long t = arrivals.next(); t != ArrivalProcess.END; t = arrivals.next()) {
            assertThat(t).isGreaterThanOrEqualTo(previous).isLessThan(horizon);
            double gap = (t - previous) / 1e9;
            sumGap += gap;
            sumGapSquared += gap * gap;
            previous = t;
            count++;
        }
        double expected = rate * 100;
        assertThat((double) count).isCloseTo(expected, within(4 * Math.sqrt(expected)));
        double mean = sumGap / count;
        double stdDev = Math.sqrt(sumGapSquared / count - mean * mean);
        assertThat(mean).isCloseTo(1 / rate, within(0.01 / rate));
        assertThat(stdDev / mean).isCloseTo(1.0, within(0.01)); // CV = 1 for the exponential distribution
        assertThat(arrivals.next()).isEqualTo(ArrivalProcess.END);
    }

    @Test
    void countsPerSegmentFollowProfileTimesMmppMultiplier() {
        RateProfile profile = new RateProfile.Steps(List.of(
                new RateProfile.Steps.Step(Duration.ZERO, 1000),
                new RateProfile.Steps.Step(Duration.ofSeconds(100), 3000)));
        long horizon = 200 * SECOND;
        MmppConfig config = new MmppConfig(
                List.of(new MmppConfig.Level("normal", 1), new MmppConfig.Level("burst", 4)),
                Map.of("normal", Map.of("burst", 0.1), "burst", Map.of("normal", 0.2)));
        MmppPath mmpp = MmppPath.generate(config, horizon, new SplittableRandom(3));
        ArrivalProcess arrivals = new ArrivalProcess(profile, mmpp, horizon, new SplittableRandom(4));

        long[] counts = new long[mmpp.segmentCount()];
        for (long t = arrivals.next(); t != ArrivalProcess.END; t = arrivals.next()) {
            counts[mmpp.segmentAt(t)]++;
        }
        assertThat(mmpp.segmentCount()).isGreaterThan(10);
        double totalExpected = 0;
        long total = 0;
        for (int s = 0; s < counts.length; s++) {
            double expected = integral(profile, mmpp.segmentStart(s), mmpp.segmentEnd(s)) * mmpp.multiplier(s);
            assertThat((double) counts[s]).isCloseTo(expected, within(5 * Math.sqrt(expected) + 5));
            totalExpected += expected;
            total += counts[s];
        }
        assertThat((double) total).isCloseTo(totalExpected, within(4 * Math.sqrt(totalExpected)));
    }

    @Test
    void dailyProfileShapeIsFollowedByThinning() {
        List<Double> factors = new java.util.ArrayList<>(java.util.Collections.nCopies(24, 0.2));
        factors.set(20, 1.0);
        RateProfile profile = new RateProfile.Daily(Duration.ofSeconds(240), 5000, factors); // 10 s per hour
        long horizon = 240 * SECOND;
        MmppPath mmpp = MmppPath.generate(MmppConfig.NONE, horizon, new SplittableRandom(5));
        ArrivalProcess arrivals = new ArrivalProcess(profile, mmpp, horizon, new SplittableRandom(6));
        long[] perHour = new long[24];
        for (long t = arrivals.next(); t != ArrivalProcess.END; t = arrivals.next()) {
            perHour[(int) (t / (10 * SECOND))]++;
        }
        for (int h = 0; h < 24; h++) {
            double expected = integral(profile, h * 10 * SECOND, (h + 1) * 10 * SECOND);
            assertThat((double) perHour[h]).isCloseTo(expected, within(4 * Math.sqrt(expected)));
        }
    }

    @Test
    void sameSeedSameArrivals() {
        long horizon = 5 * SECOND;
        MmppPath mmpp = MmppPath.generate(MmppConfig.NONE, horizon, new SplittableRandom(1));
        ArrivalProcess a = new ArrivalProcess(new RateProfile.Constant(1000), mmpp, horizon, new SplittableRandom(9));
        ArrivalProcess b = new ArrivalProcess(new RateProfile.Constant(1000), mmpp, horizon, new SplittableRandom(9));
        for (long t = a.next(); t != ArrivalProcess.END; t = a.next()) {
            assertThat(b.next()).isEqualTo(t);
        }
        assertThat(b.next()).isEqualTo(ArrivalProcess.END);
    }

    /** Numerical integral of the profile in events (1 ms steps). */
    private static double integral(RateProfile profile, long from, long to) {
        double sum = 0;
        long step = 1_000_000;
        for (long t = from; t < to; t += step) {
            long dt = Math.min(step, to - t);
            sum += profile.rate(t + dt / 2) * dt / 1e9;
        }
        return sum;
    }
}
