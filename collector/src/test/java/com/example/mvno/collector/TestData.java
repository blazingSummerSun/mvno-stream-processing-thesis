package com.example.mvno.collector;

import com.example.mvno.common.model.ControlEvents;
import com.example.mvno.common.model.DeadLetter;
import com.example.mvno.common.model.EventType;
import com.example.mvno.common.model.RatedEvent;
import com.example.mvno.common.model.RejectReason;
import com.example.mvno.common.reference.ReferenceData;

final class TestData {

    private TestData() {
    }

    static RatedEvent sms(long id, int subscriber, int count, long cost) {
        return new RatedEvent(id, EventType.SMS, ReferenceData.msisdnOf(subscriber), 1_000, 2_000, 0, 0, count, 1, cost);
    }

    static RatedEvent flush(long id) {
        return new RatedEvent(id, EventType.SMS, ControlEvents.FLUSH_MSISDN, 1_000, 2_000, 0, 0, 1, 1, 10);
    }

    static DeadLetter dead(long id, RejectReason reason) {
        return new DeadLetter(id, reason, "x", "");
    }
}
