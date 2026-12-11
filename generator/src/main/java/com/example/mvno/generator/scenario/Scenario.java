package com.example.mvno.generator.scenario;

import com.example.mvno.common.model.EventType;
import com.example.mvno.common.model.RejectReason;
import com.example.mvno.common.reference.PeakHours;
import com.example.mvno.common.reference.ReferenceDataConfig;
import com.example.mvno.common.validation.EventValidator;
import com.example.mvno.common.window.WindowConfig;
import com.example.mvno.generator.event.SizeDistribution;
import com.example.mvno.generator.rate.MmppConfig;
import com.example.mvno.generator.rate.RateProfile;
import java.time.Duration;
import java.util.Collections;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * One scenario file ({@code scenarios/*.yaml}). All randomness of a run derives from {@link #seed()}.
 * Optional sections ({@code mmpp}, {@code usage}, {@code eventTimeDelay}, {@code invalid}, {@code validity},
 * {@code producer}, {@code run}) get the documented defaults; everything else is required.
 *
 * @param warmUp   the first part of the run excluded from results (and from the send-lag validity check)
 * @param producer overrides of the generator's Kafka producer defaults (property name -> value)
 * @param run      settings for the run scripts (pipeline resources, instances, p99 target); not used here
 */
public record Scenario(
        String name,
        Long seed,
        Duration duration,
        Duration warmUp,
        Rate rate,
        Map<EventType, Double> eventMix,
        Map<EventType, SizeDistribution> messageSize,
        Usage usage,
        EventTimeDelay eventTimeDelay,
        Invalid invalid,
        Subscribers subscribers,
        ReferenceDataSpec referenceData,
        WindowConfig window,
        Validity validity,
        Map<String, String> producer,
        Run run) {

    private static final Set<EventType> ALL_TYPES = EnumSet.allOf(EventType.class);

    public Scenario {
        require(name != null && !name.isBlank(), "name is required");
        Objects.requireNonNull(seed, "seed is required");
        require(duration != null && duration.isPositive(), "duration must be > 0");
        require(warmUp != null && !warmUp.isNegative() && warmUp.compareTo(duration) < 0,
                "warmUp must be >= 0 and shorter than duration");
        Objects.requireNonNull(rate, "rate is required");
        eventMix = enumMap(Objects.requireNonNull(eventMix, "eventMix is required"));
        require(eventMix.keySet().containsAll(ALL_TYPES), "eventMix needs VOICE, SMS and DATA");
        require(eventMix.values().stream().allMatch(v -> v != null && v >= 0), "eventMix shares must be >= 0");
        require(Math.abs(eventMix.values().stream().mapToDouble(Double::doubleValue).sum() - 1.0) < 1e-9,
                "eventMix shares must sum to 1");
        messageSize = enumMap(Objects.requireNonNull(messageSize, "messageSize is required"));
        require(messageSize.keySet().containsAll(ALL_TYPES), "messageSize needs VOICE, SMS and DATA");
        usage = usage == null ? Usage.DEFAULT : usage;
        eventTimeDelay = eventTimeDelay == null ? EventTimeDelay.DEFAULT : eventTimeDelay;
        invalid = invalid == null ? Invalid.DEFAULT : invalid;
        Objects.requireNonNull(subscribers, "subscribers is required");
        Objects.requireNonNull(referenceData, "referenceData is required");
        Objects.requireNonNull(window, "window is required");
        validity = validity == null ? Validity.DEFAULT : validity;
        producer = producer == null ? Map.of() : Map.copyOf(producer);
        run = run == null ? Run.DEFAULT : run;
        // No late events by construction: every event is at most eventTimeDelay.max older than the newest one.
        require(eventTimeDelay.max().compareTo(window.allowedLateness()) < 0,
                "eventTimeDelay.max must be shorter than window.allowedLateness (no late events)");
    }

    /** The same scenario with all rates multiplied by {@code factor} ({@code GEN_RATE_SCALE}). */
    public Scenario withRateScale(double factor) {
        require(factor > 0 && !Double.isInfinite(factor), "rate scale must be > 0");
        return new Scenario(name, seed, duration, warmUp, new Rate(rate.profile().scaled(factor), rate.mmpp()),
                eventMix, messageSize, usage, eventTimeDelay, invalid, subscribers, referenceData, window,
                validity, producer, run);
    }

    /** The same scenario with another duration, warm-up and seed (run overrides, see {@code GeneratorConfig}). */
    public Scenario withRun(Duration newDuration, Duration newWarmUp, long newSeed) {
        return new Scenario(name, newSeed, newDuration, newWarmUp, rate, eventMix, messageSize, usage,
                eventTimeDelay, invalid, subscribers, referenceData, window, validity, producer, run);
    }

    /** Reference data shared with the pipelines (same seed and config -> same data). */
    public ReferenceDataConfig referenceDataConfig() {
        return new ReferenceDataConfig(referenceData.seed(), subscribers.count(), referenceData.tariffPlanCount(),
                referenceData.peakHours());
    }

    /** Rate function: deterministic profile times the MMPP level multiplier. */
    public record Rate(RateProfile profile, MmppConfig mmpp) {
        public Rate {
            Objects.requireNonNull(profile, "rate.profile is required");
            mmpp = mmpp == null ? MmppConfig.NONE : mmpp;
        }
    }

    /**
     * Usage amounts. Voice duration ~ exponential(mean), SMS count ~ uniform 1..smsCountMax,
     * data bytes ~ log-normal(median, sigma); all clamped to the validator's ranges.
     */
    public record Usage(double voiceDurationSecMean, int smsCountMax, double dataBytesMedian,
                        double dataBytesSigma, int cellCount) {
        public static final Usage DEFAULT = new Usage(120, 3, 2_000_000, 1.0, 10_000);

        public Usage {
            require(voiceDurationSecMean >= 1, "usage.voiceDurationSecMean must be >= 1");
            require(smsCountMax >= 1 && smsCountMax <= EventValidator.MAX_SMS_COUNT,
                    "usage.smsCountMax must be 1.." + EventValidator.MAX_SMS_COUNT);
            require(dataBytesMedian >= 1 && dataBytesSigma >= 0, "usage.dataBytes* out of range");
            require(cellCount >= 1, "usage.cellCount must be >= 1");
        }
    }

    /** eventTime = scheduledSendTime - U(min, max): the usage happened shortly before it is reported. */
    public record EventTimeDelay(Duration min, Duration max) {
        public static final EventTimeDelay DEFAULT = new EventTimeDelay(Duration.ZERO, Duration.ofSeconds(1));

        public EventTimeDelay {
            require(min != null && max != null && !min.isNegative() && max.compareTo(min) >= 0,
                    "eventTimeDelay needs 0 <= min <= max");
        }
    }

    /** Share of deliberately invalid events and the relative weight of each reject reason. */
    public record Invalid(double share, Map<RejectReason, Double> weights) {
        public static final Invalid DEFAULT = new Invalid(0.005, null);

        public Invalid {
            require(share >= 0 && share <= 1, "invalid.share must be in 0..1");
            if (weights == null) {
                weights = new EnumMap<>(RejectReason.class);
                for (RejectReason reason : RejectReason.values()) {
                    weights.put(reason, 1.0);
                }
            }
            weights = enumMap(weights);
            require(weights.values().stream().allMatch(w -> w != null && w >= 0), "invalid.weights must be >= 0");
            require(share == 0 || weights.values().stream().mapToDouble(Double::doubleValue).sum() > 0,
                    "invalid.weights must not all be 0");
        }
    }

    /** Subscriber population: count (index 0 reserved for flush events) and Zipf popularity exponent. */
    public record Subscribers(int count, double zipfExponent) {
        public Subscribers {
            require(count >= 2 && count <= ReferenceDataConfig.MAX_SUBSCRIBERS,
                    "subscribers.count must be 2.." + ReferenceDataConfig.MAX_SUBSCRIBERS);
            require(zipfExponent >= 0, "subscribers.zipfExponent must be >= 0");
        }
    }

    /** Reference data settings (the subscriber count comes from {@link Subscribers}). */
    public record ReferenceDataSpec(Long seed, int tariffPlanCount, PeakHours peakHours) {
        public ReferenceDataSpec {
            Objects.requireNonNull(seed, "referenceData.seed is required");
            peakHours = peakHours == null ? PeakHours.DEFAULT : peakHours;
        }
    }

    /**
     * The run is invalid if the given percentile of the send lag after warm-up exceeds {@code maxSendLag}
     * (and also if any producer error occurred or not all events were acknowledged).
     */
    public record Validity(double sendLagPercentile, Duration maxSendLag) {
        public static final Validity DEFAULT = new Validity(99.9, Duration.ofMillis(10));

        public Validity {
            require(sendLagPercentile > 0 && sendLagPercentile <= 100, "validity.sendLagPercentile must be in (0, 100]");
            require(maxSendLag != null && maxSendLag.isPositive(), "validity.maxSendLag must be > 0");
        }
    }

    /** Settings for the run scripts (Phase 7). Recorded and printed by the generator, not used by it. */
    public record Run(int instances, double cpus, String memory, Duration p99Target, Duration restartAt) {
        public static final Run DEFAULT = new Run(1, 2, "2g", Duration.ofMillis(500), null);

        public Run {
            require(instances >= 1, "run.instances must be >= 1");
            require(cpus > 0, "run.cpus must be > 0");
            memory = memory == null ? "2g" : memory;
            p99Target = p99Target == null ? Duration.ofMillis(500) : p99Target;
        }
    }

    private static <K, V> Map<K, V> enumMap(Map<K, V> map) {
        return Collections.unmodifiableMap(new LinkedHashMap<>(map));
    }

    static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalArgumentException(message);
        }
    }
}
