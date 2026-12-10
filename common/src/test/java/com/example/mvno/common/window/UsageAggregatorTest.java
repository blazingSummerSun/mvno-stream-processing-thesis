package com.example.mvno.common.window;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.example.mvno.common.model.EventType;
import com.example.mvno.common.model.RatedEvent;
import com.example.mvno.common.model.UsageAggregate;
import org.junit.jupiter.api.Test;

class UsageAggregatorTest {

    private static final long MINUTE = 60_000_000L;
    private static final String MSISDN = "999000000001";
    private final UsageAggregator aggregator = new UsageAggregator(new TumblingWindows(MINUTE));

    @Test
    void sumsEventsOfOneWindow() {
        UsageAggregate result = aggregator.initial();
        result = aggregator.add(result, rated(1, EventType.VOICE, MINUTE + 5, 30, 0, 0, 100));
        result = aggregator.add(result, rated(2, EventType.SMS, MINUTE + 10, 0, 0, 2, 40));
        result = aggregator.add(result, rated(3, EventType.DATA, 2 * MINUTE - 1, 0, 4_096, 0, 7));
        assertThat(result).isEqualTo(new UsageAggregate(MSISDN, MINUTE, 2 * MINUTE, 3, 30, 4_096, 2, 147));
    }

    @Test
    void initialIsEmptyAndNotModified() {
        UsageAggregate initial = aggregator.initial();
        assertThat(initial.eventCount()).isZero();
        assertThat(initial.msisdn()).isNull();
        aggregator.add(initial, rated(1, EventType.SMS, 0, 0, 0, 1, 1));
        assertThat(initial).isEqualTo(aggregator.initial());
    }

    @Test
    void rejectsEventOfAnotherWindowOrSubscriber() {
        UsageAggregate one = aggregator.add(aggregator.initial(), rated(1, EventType.SMS, 0, 0, 0, 1, 1));
        assertThatThrownBy(() -> aggregator.add(one, rated(2, EventType.SMS, MINUTE, 0, 0, 1, 1)))
                .isInstanceOf(IllegalArgumentException.class);
        RatedEvent other = new RatedEvent(3, EventType.SMS, "999000000002", 0, 0, 0, 0, 1, 0, 1);
        assertThatThrownBy(() -> aggregator.add(one, other)).isInstanceOf(IllegalArgumentException.class);
    }

    private static RatedEvent rated(long id, EventType type, long eventTime, int duration, long bytes, int sms,
                                    long cost) {
        return new RatedEvent(id, type, MSISDN, eventTime, eventTime, duration, bytes, sms, 0, cost);
    }
}
