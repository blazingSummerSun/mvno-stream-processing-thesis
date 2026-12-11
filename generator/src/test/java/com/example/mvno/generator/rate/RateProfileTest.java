package com.example.mvno.generator.rate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class RateProfileTest {

    private static final long SECOND = 1_000_000_000L;

    @Test
    void constant() {
        RateProfile p = new RateProfile.Constant(500);
        assertThat(p.rate(0)).isEqualTo(500);
        assertThat(p.rate(3600 * SECOND)).isEqualTo(500);
        assertThat(p.maxRate()).isEqualTo(500);
        assertThat(p.scaled(2).rate(0)).isEqualTo(1000);
    }

    @Test
    void stepsHoldFromTheirOffsetUntilTheNextStep() {
        RateProfile p = new RateProfile.Steps(List.of(
                new RateProfile.Steps.Step(Duration.ZERO, 100),
                new RateProfile.Steps.Step(Duration.ofSeconds(10), 300),
                new RateProfile.Steps.Step(Duration.ofSeconds(20), 0)));
        assertThat(p.rate(0)).isEqualTo(100);
        assertThat(p.rate(10 * SECOND - 1)).isEqualTo(100);
        assertThat(p.rate(10 * SECOND)).isEqualTo(300);
        assertThat(p.rate(20 * SECOND)).isEqualTo(0);
        assertThat(p.rate(1000 * SECOND)).isEqualTo(0);
        assertThat(p.maxRate()).isEqualTo(300);
    }

    @Test
    void stepsMustStartAtZeroAndIncrease() {
        assertThatThrownBy(() -> new RateProfile.Steps(List.of(
                new RateProfile.Steps.Step(Duration.ofSeconds(1), 100)))).hasMessageContaining("PT0S");
        assertThatThrownBy(() -> new RateProfile.Steps(List.of(
                new RateProfile.Steps.Step(Duration.ZERO, 100),
                new RateProfile.Steps.Step(Duration.ZERO, 200)))).hasMessageContaining("increasing");
    }

    @Test
    void dailyCurveInterpolatesBetweenHourMidpointsAndWraps() {
        List<Double> factors = new ArrayList<>();
        for (int h = 0; h < 24; h++) {
            factors.add(h / 23.0);       // 0 at hour 0 ... 1 at hour 23
        }
        // 24 minutes per day: one compressed hour = 60 s
        RateProfile.Daily p = new RateProfile.Daily(Duration.ofMinutes(24), 1000, factors);
        long hour = 60 * SECOND;
        assertThat(p.rate(hour / 2)).isCloseTo(0, within(1e-9));                   // middle of hour 0
        assertThat(p.rate(10 * hour + hour / 2)).isCloseTo(1000 * 10 / 23.0, within(1e-6));
        assertThat(p.rate(10 * hour + hour)).isCloseTo(1000 * 10.5 / 23.0, within(1e-6)); // half-way 10 -> 11
        assertThat(p.rate(23 * hour + hour / 2)).isCloseTo(1000, within(1e-6));     // peak
        assertThat(p.rate(24 * hour - 1)).isCloseTo(500, within(1e-3));             // half-way 23 -> 0 (wrap)
        assertThat(p.rate(0)).isCloseTo(500, within(1e-3));
        assertThat(p.rate(24 * hour + 10 * hour + hour / 2)).isCloseTo(p.rate(10 * hour + hour / 2), within(1e-9));
        assertThat(p.maxRate()).isCloseTo(1000, within(1e-9));
    }

    @Test
    void dailyCurveNeedsTwentyFourFactors() {
        assertThatThrownBy(() -> new RateProfile.Daily(Duration.ofMinutes(24), 1000, List.of(1.0)))
                .hasMessageContaining("24 values");
    }
}
