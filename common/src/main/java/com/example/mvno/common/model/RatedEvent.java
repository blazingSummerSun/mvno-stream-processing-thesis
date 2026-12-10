package com.example.mvno.common.model;

/**
 * A valid, enriched and rated event (output topic {@code rated-events}, one per valid input event).
 * Carries the usage amounts so that window aggregation can be computed from rated events alone.
 *
 * @param costMicros cost in micro-units of the currency (1 unit = 1_000_000), exact integer arithmetic
 */
public record RatedEvent(
        long eventId,
        EventType type,
        String msisdn,
        long eventTime,
        long scheduledSendTime,
        int durationSec,
        long bytes,
        int smsCount,
        int tariffPlanId,
        long costMicros) {
}
