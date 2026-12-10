package com.example.mvno.common.model;

/**
 * One charging event as produced by the generator (input topic {@code cdr-events}).
 *
 * <p>The record is flat on purpose: one simple JSON schema for all event types. Only the usage field that
 * matches {@link #type()} is positive, the others are 0; the validator enforces this. The record itself does
 * not validate, because invalid events must be representable (they are generated on purpose).
 *
 * @param eventId           unique, monotonically increasing per generator run
 * @param type              event type
 * @param msisdn            subscriber number, also the Kafka key
 * @param imsi              subscriber identity (15 digits)
 * @param cellId            radio cell where the usage happened
 * @param eventTime         when the usage happened, epoch microseconds
 * @param scheduledSendTime intended (not actual) send time, epoch microseconds; latency is measured from it
 * @param durationSec       call duration, {@link EventType#VOICE} only
 * @param bytes             transferred bytes, {@link EventType#DATA} only
 * @param smsCount          number of SMS, {@link EventType#SMS} only
 * @param padding           ASCII filler that brings the serialized message to its target size
 */
public record TrafficEvent(
        long eventId,
        EventType type,
        String msisdn,
        String imsi,
        String cellId,
        long eventTime,
        long scheduledSendTime,
        int durationSec,
        long bytes,
        int smsCount,
        String padding) {

    /** Returns a copy with a different padding. */
    public TrafficEvent withPadding(String newPadding) {
        return new TrafficEvent(eventId, type, msisdn, imsi, cellId, eventTime, scheduledSendTime,
                durationSec, bytes, smsCount, newPadding);
    }
}
