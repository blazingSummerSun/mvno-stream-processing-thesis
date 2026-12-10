package com.example.mvno.common.reference;

/**
 * Parameters of the deterministic reference data. The same config gives identical data in every process.
 *
 * @param seed            random seed
 * @param subscriberCount number of subscribers, 1..999_999_999
 * @param tariffPlanCount number of tariff plans, 1..127
 * @param peakHours       daily peak period used by rating
 */
public record ReferenceDataConfig(long seed, int subscriberCount, int tariffPlanCount, PeakHours peakHours) {

    public static final int MAX_SUBSCRIBERS = 999_999_999;
    public static final int MAX_TARIFF_PLANS = Byte.MAX_VALUE;

    public ReferenceDataConfig {
        if (subscriberCount < 1 || subscriberCount > MAX_SUBSCRIBERS) {
            throw new IllegalArgumentException("subscriberCount must be 1.." + MAX_SUBSCRIBERS);
        }
        if (tariffPlanCount < 1 || tariffPlanCount > MAX_TARIFF_PLANS) {
            throw new IllegalArgumentException("tariffPlanCount must be 1.." + MAX_TARIFF_PLANS);
        }
        if (peakHours == null) {
            throw new IllegalArgumentException("peakHours is required");
        }
    }
}
