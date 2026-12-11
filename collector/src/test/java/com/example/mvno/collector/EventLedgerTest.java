package com.example.mvno.collector;

import static com.example.mvno.collector.TestData.dead;
import static com.example.mvno.collector.TestData.flush;
import static com.example.mvno.collector.TestData.sms;
import static org.assertj.core.api.Assertions.assertThat;

import com.example.mvno.common.model.EventType;
import com.example.mvno.common.model.RejectReason;
import com.example.mvno.common.run.ExpectedReport;
import com.example.mvno.common.run.LagSummary;
import com.example.mvno.common.run.TypeTotals;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.roaringbitmap.longlong.Roaring64Bitmap;

class EventLedgerTest {

    /** Expected: valid ids 1..5 (SMS, 1 message, cost 100 each), one MALFORMED and one MISSING_FIELD reject. */
    private static ExpectedReport expected() {
        Map<EventType, TypeTotals> perType = new EnumMap<>(EventType.class);
        perType.put(EventType.VOICE, TypeTotals.ZERO);
        perType.put(EventType.SMS, new TypeTotals(5, 0, 0, 5, 500));
        perType.put(EventType.DATA, TypeTotals.ZERO);
        Map<RejectReason, Long> rejected = new EnumMap<>(RejectReason.class);
        for (RejectReason r : RejectReason.values()) {
            rejected.put(r, 0L);
        }
        rejected.put(RejectReason.MALFORMED_PAYLOAD, 1L);
        rejected.put(RejectReason.MISSING_FIELD, 1L);
        return new ExpectedReport("s", 1, 1, Map.of(), "cdr-events", 12, 0, 100, 10, 1, 7, 7, 19, 19, 0, 5, rejected,
                perType, 500, null, null, LagSummary.EMPTY, LagSummary.EMPTY, Map.of(), true, List.of());
    }

    private static final Roaring64Bitmap VALID = Roaring64Bitmap.bitmapOf(1, 2, 3, 4, 5);

    @Test
    void allEventsOnceIsACleanResult() {
        EventLedger ledger = new EventLedger();
        for (long id = 1; id <= 5; id++) {
            assertThat(ledger.onRated(sms(id, 7, 1, 100))).isEqualTo(EventLedger.Kind.FIRST);
        }
        assertThat(ledger.onDeadLetter(dead(0, RejectReason.MALFORMED_PAYLOAD))).isFalse();
        assertThat(ledger.onDeadLetter(dead(6, RejectReason.MISSING_FIELD))).isFalse();
        EventLedger.Result r = ledger.result(VALID, expected());
        assertThat(r.lost()).isZero();
        assertThat(r.duplicates()).isZero();
        assertThat(r.unexpected()).isZero();
        assertThat(r.deadLettersMatch()).isTrue();
        assertThat(r.ratingMatches()).isTrue();
        assertThat(r.receivedDistinctTotals()).isEqualTo(new TypeTotals(5, 0, 0, 5, 500));
    }

    @Test
    void duplicatesAreCountedOnceAndLeaveTheTotalsAlone() {
        EventLedger ledger = new EventLedger();
        for (long id = 1; id <= 5; id++) {
            ledger.onRated(sms(id, 7, 1, 100));
        }
        assertThat(ledger.onRated(sms(3, 7, 1, 100))).isEqualTo(EventLedger.Kind.DUPLICATE);
        assertThat(ledger.onRated(sms(3, 7, 1, 100))).isEqualTo(EventLedger.Kind.DUPLICATE);
        EventLedger.Result r = ledger.result(VALID, expected());
        assertThat(r.duplicates()).isEqualTo(2);
        assertThat(r.lost()).isZero();
        assertThat(r.ratingMatches()).isTrue();
    }

    @Test
    void lostAndUnexpectedIdsAreExact() {
        EventLedger ledger = new EventLedger();
        ledger.onRated(sms(1, 7, 1, 100));
        ledger.onRated(sms(2, 7, 1, 100));
        ledger.onRated(sms(4, 7, 1, 100));
        ledger.onRated(sms(99, 7, 1, 100)); // e.g. an invalid event that was wrongly rated
        EventLedger.Result r = ledger.result(VALID, expected());
        assertThat(r.lost()).isEqualTo(2);
        assertThat(r.firstLostIds()).containsExactly(3L, 5L);
        assertThat(r.unexpected()).isEqualTo(1);
        assertThat(r.firstUnexpectedIds()).containsExactly(99L);
        assertThat(r.ratingMatches()).isFalse();
    }

    @Test
    void flushEventsAreKeptApart() {
        EventLedger ledger = new EventLedger();
        assertThat(ledger.onRated(flush(100))).isEqualTo(EventLedger.Kind.FLUSH);
        assertThat(ledger.onRated(flush(100))).isEqualTo(EventLedger.Kind.FLUSH);
        assertThat(ledger.onRated(flush(101))).isEqualTo(EventLedger.Kind.FLUSH);
        assertThat(ledger.distinctFlushEvents()).isEqualTo(2);
        EventLedger.Result r = ledger.result(new Roaring64Bitmap(), expected());
        assertThat(r.unexpected()).isZero();
        assertThat(r.duplicates()).isZero();
        assertThat(r.flushEventsReceived()).isEqualTo(2);
    }

    @Test
    void deadLetterDuplicatesByIdAndMalformedOnlyByCount() {
        EventLedger ledger = new EventLedger();
        ledger.onDeadLetter(dead(6, RejectReason.MISSING_FIELD));
        assertThat(ledger.onDeadLetter(dead(6, RejectReason.MISSING_FIELD))).isTrue();
        ledger.onDeadLetter(dead(0, RejectReason.MALFORMED_PAYLOAD));
        ledger.onDeadLetter(dead(0, RejectReason.MALFORMED_PAYLOAD)); // no id: shows up as one too many
        EventLedger.Result r = ledger.result(VALID, expected());
        assertThat(r.deadLetterDuplicates()).isEqualTo(1);
        assertThat(r.deadLettersReceived().get(RejectReason.MISSING_FIELD)).isEqualTo(1);
        assertThat(r.deadLettersReceived().get(RejectReason.MALFORMED_PAYLOAD)).isEqualTo(2);
        assertThat(r.deadLettersMatch()).isFalse();
    }
}
