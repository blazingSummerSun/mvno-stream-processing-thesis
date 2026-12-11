package com.example.mvno.common.run;

import com.example.mvno.common.model.RatedEvent;

/** Totals of the valid events of one type (or of all types): count, usage sums and cost in micro-units. */
public record TypeTotals(long events, long durationSec, long bytes, long smsCount, long costMicros) {

    public static final TypeTotals ZERO = new TypeTotals(0, 0, 0, 0, 0);

    public TypeTotals plus(RatedEvent e) {
        return new TypeTotals(events + 1, durationSec + e.durationSec(), bytes + e.bytes(),
                smsCount + e.smsCount(), costMicros + e.costMicros());
    }

    public TypeTotals plus(TypeTotals o) {
        return new TypeTotals(events + o.events, durationSec + o.durationSec, bytes + o.bytes,
                smsCount + o.smsCount, costMicros + o.costMicros);
    }

    public TypeTotals minus(TypeTotals o) {
        return new TypeTotals(events - o.events, durationSec - o.durationSec, bytes - o.bytes,
                smsCount - o.smsCount, costMicros - o.costMicros);
    }
}
