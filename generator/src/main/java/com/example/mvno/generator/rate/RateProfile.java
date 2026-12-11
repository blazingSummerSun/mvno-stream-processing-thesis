package com.example.mvno.generator.rate;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.time.Duration;
import java.util.List;

/**
 * Deterministic rate profile r(t) in events per second, as a function of the offset from the start of the run.
 * The MMPP level multiplier is applied on top of it (see {@link ArrivalProcess}).
 */
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes({
        @JsonSubTypes.Type(value = RateProfile.Constant.class, name = "constant"),
        @JsonSubTypes.Type(value = RateProfile.Steps.class, name = "steps"),
        @JsonSubTypes.Type(value = RateProfile.Daily.class, name = "daily"),
})
public sealed interface RateProfile {

    /** Rate in events per second at {@code offsetNanos} after the start. */
    double rate(long offsetNanos);

    /** Upper bound of {@link #rate(long)} over the whole run (used as the thinning bound). */
    double maxRate();

    /** The same profile with all rates multiplied by {@code factor}. */
    RateProfile scaled(double factor);

    /** Constant rate. */
    record Constant(double rate) implements RateProfile {
        public Constant {
            requirePositive(rate, "constant rate");
        }

        @Override
        public double rate(long offsetNanos) {
            return rate;
        }

        @Override
        public double maxRate() {
            return rate;
        }

        @Override
        public RateProfile scaled(double factor) {
            return new Constant(rate * factor);
        }
    }

    /** Piecewise constant rate: each step holds from its {@code at} offset until the next step. */
    record Steps(List<Step> steps) implements RateProfile {

        public record Step(Duration at, double rate) {
            public Step {
                if (at == null || at.isNegative()) {
                    throw new IllegalArgumentException("step 'at' must be >= 0");
                }
                if (!(rate >= 0)) {
                    throw new IllegalArgumentException("step rate must be >= 0");
                }
            }
        }

        public Steps {
            if (steps == null || steps.isEmpty()) {
                throw new IllegalArgumentException("steps must not be empty");
            }
            steps = List.copyOf(steps);
            if (!steps.getFirst().at().isZero()) {
                throw new IllegalArgumentException("the first step must start at PT0S");
            }
            for (int i = 1; i < steps.size(); i++) {
                if (steps.get(i).at().compareTo(steps.get(i - 1).at()) <= 0) {
                    throw new IllegalArgumentException("step offsets must be strictly increasing");
                }
            }
            requirePositive(steps.stream().mapToDouble(Step::rate).max().orElse(0), "max step rate");
        }

        @Override
        public double rate(long offsetNanos) {
            double rate = steps.getFirst().rate();
            for (Step step : steps) {
                if (step.at().toNanos() > offsetNanos) {
                    break;
                }
                rate = step.rate();
            }
            return rate;
        }

        @Override
        public double maxRate() {
            return steps.stream().mapToDouble(Step::rate).max().orElseThrow();
        }

        @Override
        public RateProfile scaled(double factor) {
            return new Steps(steps.stream().map(s -> new Step(s.at(), s.rate() * factor)).toList());
        }
    }

    /**
     * A 24-hour curve compressed into {@code period} and repeated: {@code hourlyFactors[h]} (0..1) times
     * {@code peakRate} is the rate at the middle of hour h; between hour midpoints the rate is interpolated
     * linearly, and hour 23 connects back to hour 0.
     */
    record Daily(Duration period, double peakRate, List<Double> hourlyFactors) implements RateProfile {

        public Daily {
            if (period == null || period.isNegative() || period.isZero()) {
                throw new IllegalArgumentException("daily period must be > 0");
            }
            requirePositive(peakRate, "daily peakRate");
            if (hourlyFactors == null || hourlyFactors.size() != 24) {
                throw new IllegalArgumentException("daily hourlyFactors must have 24 values");
            }
            hourlyFactors = List.copyOf(hourlyFactors);
            for (double f : hourlyFactors) {
                if (!(f >= 0 && f <= 1)) {
                    throw new IllegalArgumentException("daily hourlyFactors must be in 0..1");
                }
            }
            requirePositive(hourlyFactors.stream().mapToDouble(Double::doubleValue).max().orElse(0),
                    "max hourly factor");
        }

        @Override
        public double rate(long offsetNanos) {
            long periodNanos = period.toNanos();
            double hour = (double) Math.floorMod(offsetNanos, periodNanos) / periodNanos * 24.0;
            double x = hour - 0.5;                 // position relative to the hour midpoints
            double floor = Math.floor(x);
            double fraction = x - floor;
            int from = Math.floorMod((int) floor, 24);
            int to = (from + 1) % 24;
            return peakRate * (hourlyFactors.get(from) * (1 - fraction) + hourlyFactors.get(to) * fraction);
        }

        @Override
        public double maxRate() {
            return peakRate * hourlyFactors.stream().mapToDouble(Double::doubleValue).max().orElseThrow();
        }

        @Override
        public RateProfile scaled(double factor) {
            return new Daily(period, peakRate * factor, hourlyFactors);
        }
    }

    private static void requirePositive(double value, String what) {
        if (!(value > 0) || Double.isInfinite(value)) {
            throw new IllegalArgumentException(what + " must be > 0");
        }
    }
}
