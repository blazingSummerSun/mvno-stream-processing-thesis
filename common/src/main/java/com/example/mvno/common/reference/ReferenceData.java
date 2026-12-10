package com.example.mvno.common.reference;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.SplittableRandom;

/**
 * Immutable in-memory subscribers and tariff plans, generated deterministically from a seed.
 *
 * <p>Compact layout: subscriber {@code i} has msisdn {@code "999" + i (9 digits)} and imsi
 * {@code "00101" + i (10 digits)} (test network MCC 001 / MNC 01), so only the tariff plan of each subscriber
 * is stored ({@code byte[]}, ~1 MB per million subscribers). A lookup parses the msisdn back to the index.
 *
 * <p>Equality compares the generated content (plans, plan assignment, peak hours), not the config.
 */
public final class ReferenceData {

    static final String MSISDN_PREFIX = "999";
    static final String IMSI_PREFIX = "00101";
    private static final int MSISDN_LENGTH = 12;

    private final List<TariffPlan> tariffPlans;
    private final byte[] planOfSubscriber;
    private final PeakHours peakHours;

    private ReferenceData(List<TariffPlan> tariffPlans, byte[] planOfSubscriber, PeakHours peakHours) {
        this.tariffPlans = tariffPlans;
        this.planOfSubscriber = planOfSubscriber;
        this.peakHours = peakHours;
    }

    public static ReferenceData generate(ReferenceDataConfig config) {
        SplittableRandom random = new SplittableRandom(config.seed());
        TariffPlan[] plans = new TariffPlan[config.tariffPlanCount()];
        for (int id = 0; id < plans.length; id++) {
            plans[id] = new TariffPlan(
                    id,
                    "PLAN-" + id,
                    random.nextLong(50_000, 200_001),   // 0.05 - 0.20 per minute
                    random.nextLong(20_000, 100_001),   // 0.02 - 0.10 per SMS
                    random.nextLong(1_000, 20_001),     // 0.001 - 0.02 per MiB
                    random.nextInt(0, 51));             // 0 - 50 % peak surcharge
        }
        byte[] planOfSubscriber = new byte[config.subscriberCount()];
        for (int i = 0; i < planOfSubscriber.length; i++) {
            planOfSubscriber[i] = (byte) random.nextInt(plans.length);
        }
        return new ReferenceData(List.of(plans), planOfSubscriber, config.peakHours());
    }

    /** Msisdn of the subscriber with the given index (also valid for indexes outside the data = unknown). */
    public static String msisdnOf(int subscriberIndex) {
        if (subscriberIndex < 0 || subscriberIndex > ReferenceDataConfig.MAX_SUBSCRIBERS) {
            throw new IllegalArgumentException("index out of range: " + subscriberIndex);
        }
        return MSISDN_PREFIX + zeroPadded(subscriberIndex, 9);
    }

    /** Imsi of the subscriber with the given index. */
    public static String imsiOf(int subscriberIndex) {
        return IMSI_PREFIX + zeroPadded(subscriberIndex, 10);
    }

    /** Same result as {@code String.format("%0<width>d")}, without parsing a format string on the hot path. */
    private static String zeroPadded(int value, int width) {
        String digits = Integer.toString(value);
        return "0".repeat(width - digits.length()) + digits;
    }

    public Optional<Subscriber> subscriber(String msisdn) {
        int index = indexOf(msisdn);
        if (index < 0 || index >= planOfSubscriber.length) {
            return Optional.empty();
        }
        return Optional.of(new Subscriber(msisdn, imsiOf(index), planOfSubscriber[index]));
    }

    public TariffPlan tariffPlan(int id) {
        return tariffPlans.get(id);
    }

    public List<TariffPlan> tariffPlans() {
        return tariffPlans;
    }

    public int subscriberCount() {
        return planOfSubscriber.length;
    }

    public PeakHours peakHours() {
        return peakHours;
    }

    /** Parses {@code "999" + 9 digits}; returns -1 for anything else. */
    private static int indexOf(String msisdn) {
        if (msisdn == null || msisdn.length() != MSISDN_LENGTH || !msisdn.startsWith(MSISDN_PREFIX)) {
            return -1;
        }
        int index = 0;
        for (int i = MSISDN_PREFIX.length(); i < MSISDN_LENGTH; i++) {
            char c = msisdn.charAt(i);
            if (c < '0' || c > '9') {
                return -1;
            }
            index = index * 10 + (c - '0');
        }
        return index;
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof ReferenceData other
                && tariffPlans.equals(other.tariffPlans)
                && Arrays.equals(planOfSubscriber, other.planOfSubscriber)
                && peakHours.equals(other.peakHours);
    }

    @Override
    public int hashCode() {
        return 31 * (31 * tariffPlans.hashCode() + Arrays.hashCode(planOfSubscriber)) + peakHours.hashCode();
    }

    @Override
    public String toString() {
        return "ReferenceData[subscribers=" + planOfSubscriber.length + ", tariffPlans=" + tariffPlans.size()
                + ", peakHours=" + peakHours + "]";
    }
}
