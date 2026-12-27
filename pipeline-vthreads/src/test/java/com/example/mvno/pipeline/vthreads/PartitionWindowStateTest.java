package com.example.mvno.pipeline.vthreads;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.mvno.common.model.ControlEvents;
import com.example.mvno.common.model.EventType;
import com.example.mvno.common.model.RatedEvent;
import com.example.mvno.common.model.UsageAggregate;
import com.example.mvno.common.window.WindowConfig;
import java.util.ArrayList;
import org.junit.jupiter.api.Test;

class PartitionWindowStateTest {
    private static RatedEvent sms(long id, String number, long time) {
        return new RatedEvent(id, EventType.SMS, number, time, time, 0, 0, 1, 0, 10);
    }

    @Test
    void closesExactlyAtTheGraceBoundaryAndFlushesAllRemainingSubscribers() {
        var state = new PartitionWindowState(WindowConfig.DEFAULT);
        var emitted = new ArrayList<UsageAggregate>();
        String a = "999000000001";
        String b = "999000000002";
        state.add(sms(1, a, 64_999_999), emitted::add);
        assertThat(state.add(sms(2, a, 59_999_999), emitted::add)).isTrue();
        assertThat(emitted).isEmpty();
        state.add(sms(3, b, 65_000_000), emitted::add);
        assertThat(emitted).containsExactly(new UsageAggregate(a, 0, 60_000_000, 1, 0, 0, 1, 10));
        assertThat(state.add(sms(4, b, 59_999_999), emitted::add)).isFalse();
        emitted.clear();
        state.add(sms(5, ControlEvents.FLUSH_MSISDN, 126_000_000), emitted::add);
        assertThat(emitted).containsExactlyInAnyOrder(
                new UsageAggregate(a, 60_000_000, 120_000_000, 1, 0, 0, 1, 10),
                new UsageAggregate(b, 60_000_000, 120_000_000, 1, 0, 0, 1, 10));
    }
}
