package com.example.mvno.common.reference;

/**
 * Prices of one tariff plan, all in micro-units of the currency (1 unit = 1_000_000).
 *
 * @param peakSurchargePercent extra charge in percent during {@link PeakHours}
 */
public record TariffPlan(
        int id,
        String name,
        long voicePerMinuteMicros,
        long smsPriceMicros,
        long dataPerMibMicros,
        int peakSurchargePercent) {
}
