package com.example.mvno.collector;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.mvno.common.model.ControlEvents;
import com.example.mvno.common.model.UsageAggregate;
import com.example.mvno.common.reference.ReferenceData;
import com.example.mvno.common.run.TypeTotals;
import org.junit.jupiter.api.Test;

class AggregateCheckTest {

    private static final long T0 = 1_765_000_000_000_000L;
    private static final long MINUTE = 60_000_000L;
    private static final TypeTotals EXPECTED = new TypeTotals(5, 100, 2000, 3, 900);

    private static UsageAggregate agg(int subscriber, long windowStart, long events, long duration, long bytes,
                                      long sms, long cost) {
        return new UsageAggregate(ReferenceData.msisdnOf(subscriber), windowStart, windowStart + MINUTE, events,
                duration, bytes, sms, cost);
    }

    private static AggregateCheck complete() {
        AggregateCheck check = new AggregateCheck(T0);
        check.onAggregate(agg(1, T0, 2, 100, 0, 0, 400));
        check.onAggregate(agg(2, T0, 2, 0, 2000, 0, 300));
        check.onAggregate(agg(1, T0 + MINUTE, 1, 0, 0, 3, 200));
        return check;
    }

    @Test
    void sumsEqualToTheExpectedTotalsMatch() {
        AggregateCheck.Result r = complete().result(EXPECTED, null, true);
        assertThat(r.status()).isEqualTo(AggregateCheck.Status.MATCH);
        assertThat(r.difference()).isEqualTo(TypeTotals.ZERO);
        assertThat(r.records()).isEqualTo(3);
    }

    @Test
    void windowEmittedTwiceIsADifferenceWithDuplicateWindow() {
        AggregateCheck check = complete();
        assertThat(check.onAggregate(agg(2, T0, 2, 0, 2000, 0, 300))).isTrue();
        AggregateCheck.Result r = check.result(EXPECTED, 0L, true);
        assertThat(r.status()).isEqualTo(AggregateCheck.Status.DIFFERENCE);
        assertThat(r.duplicateWindows()).isEqualTo(1);
        assertThat(r.difference()).isEqualTo(new TypeTotals(2, 0, 2000, 0, 300));
        assertThat(r.unexplainedEvents()).isEqualTo(2);
    }

    @Test
    void lateDroppedEventsExplainAMissingCount() {
        AggregateCheck check = new AggregateCheck(T0);
        check.onAggregate(agg(1, T0, 2, 100, 0, 0, 400));
        check.onAggregate(agg(2, T0, 2, 0, 2000, 0, 300)); // one SMS event (cost 200) was late and dropped
        AggregateCheck.Result r = check.result(EXPECTED, 1L, true);
        assertThat(r.status()).isEqualTo(AggregateCheck.Status.MATCH_EXCEPT_LATE);
        assertThat(r.unexplainedEvents()).isZero();
        assertThat(check.result(EXPECTED, null, true).status()).isEqualTo(AggregateCheck.Status.DIFFERENCE);
    }

    @Test
    void flushAggregatesAreIgnoredAndBaselineIsNotApplicable() {
        AggregateCheck check = new AggregateCheck(T0);
        assertThat(check.onAggregate(new UsageAggregate(ControlEvents.FLUSH_MSISDN, T0, T0 + MINUTE, 1, 0, 0, 1, 1)))
                .isFalse();
        assertThat(check.records()).isZero();
        assertThat(check.result(EXPECTED, null, false).status()).isEqualTo(AggregateCheck.Status.NOT_APPLICABLE);
    }

    @Test
    void windowKeysDistinguishSubscribersAndWindows() {
        AggregateCheck check = new AggregateCheck(T0);
        assertThat(check.onAggregate(agg(999_999_998, T0 - MINUTE, 1, 0, 0, 1, 1))).isFalse();
        assertThat(check.onAggregate(agg(999_999_998, T0, 1, 0, 0, 1, 1))).isFalse();
        assertThat(check.onAggregate(agg(999_999_997, T0, 1, 0, 0, 1, 1))).isFalse();
        assertThat(check.onAggregate(agg(999_999_998, T0, 1, 0, 0, 1, 1))).isTrue();
    }
}
