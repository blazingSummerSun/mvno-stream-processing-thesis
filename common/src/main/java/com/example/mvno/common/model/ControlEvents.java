package com.example.mvno.common.model;

import com.example.mvno.common.reference.ReferenceData;

/**
 * Control (flush) events that the generator sends at the end of a run, one per input partition, with an
 * event time beyond the end of the last window plus the allowed lateness, so that all windows close in every
 * variant. They are ordinary valid events (they are rated and advance the watermark), sent by the reserved
 * subscriber with index 0, which the generator never uses for traffic. The collector ignores every rated event
 * of this subscriber; aggregates of it never appear, because nothing after the flush closes its window.
 */
public final class ControlEvents {

    /** Subscriber index reserved for flush events; it exists in every reference data set. */
    public static final int FLUSH_SUBSCRIBER_INDEX = 0;

    /** Msisdn of the flush subscriber ({@code "999000000000"}). */
    public static final String FLUSH_MSISDN = ReferenceData.msisdnOf(FLUSH_SUBSCRIBER_INDEX);

    /** Cell id carried by flush events (for humans reading the topic; recognition uses the msisdn). */
    public static final String FLUSH_CELL_ID = "FLUSH";

    private ControlEvents() {
    }

    public static boolean isFlush(String msisdn) {
        return FLUSH_MSISDN.equals(msisdn);
    }
}
