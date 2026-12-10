package com.example.mvno.common;

import com.example.mvno.common.model.EventType;
import com.example.mvno.common.model.TrafficEvent;

/** Valid sample events for tests. 2026-01-01T10:00:00Z (peak hour with default peak hours). */
public final class TestEvents {

    public static final long T0 = 1_767_261_600_000_000L;
    public static final String MSISDN = "999000000042";
    public static final String IMSI = "001010000000042";

    private TestEvents() {
    }

    public static TrafficEvent voice(int durationSec) {
        return new TrafficEvent(1, EventType.VOICE, MSISDN, IMSI, "cell-1", T0, T0 + 1_000, durationSec, 0, 0, "");
    }

    public static TrafficEvent sms(int count) {
        return new TrafficEvent(2, EventType.SMS, MSISDN, IMSI, "cell-1", T0, T0 + 1_000, 0, 0, count, "");
    }

    public static TrafficEvent data(long bytes) {
        return new TrafficEvent(3, EventType.DATA, MSISDN, IMSI, "cell-1", T0, T0 + 1_000, 0, bytes, 0, "");
    }
}
