package com.example.mvno.common.rating;

import com.example.mvno.common.model.RatedEvent;
import com.example.mvno.common.model.TrafficEvent;
import com.example.mvno.common.reference.PeakHours;
import com.example.mvno.common.reference.TariffPlan;

/**
 * Computes the cost of a valid event from its tariff plan. Exact integer arithmetic in micro-units, always
 * rounded up. Depends only on event fields (peak hours are taken from {@code eventTime}), never on the system
 * clock, so the generator can compute expected totals with the same class.
 */
public final class Rater {

    private static final long BYTES_PER_MIB = 1024L * 1024;

    private final PeakHours peakHours;

    public Rater(PeakHours peakHours) {
        this.peakHours = peakHours;
    }

    public RatedEvent rate(TrafficEvent e, TariffPlan plan) {
        return new RatedEvent(e.eventId(), e.type(), e.msisdn(), e.eventTime(), e.scheduledSendTime(),
                e.durationSec(), e.bytes(), e.smsCount(), plan.id(), cost(e, plan));
    }

    public long cost(TrafficEvent e, TariffPlan plan) {
        long base = switch (e.type()) {
            case VOICE -> Math.ceilDiv(e.durationSec() * plan.voicePerMinuteMicros(), 60);
            case SMS -> e.smsCount() * plan.smsPriceMicros();
            case DATA -> Math.ceilDiv(e.bytes(), BYTES_PER_MIB) * plan.dataPerMibMicros();
        };
        if (peakHours.isPeak(e.eventTime())) {
            return Math.ceilDiv(base * (100 + plan.peakSurchargePercent()), 100);
        }
        return base;
    }
}
