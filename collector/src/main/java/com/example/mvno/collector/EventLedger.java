package com.example.mvno.collector;

import com.example.mvno.common.model.ControlEvents;
import com.example.mvno.common.model.DeadLetter;
import com.example.mvno.common.model.EventType;
import com.example.mvno.common.model.RatedEvent;
import com.example.mvno.common.model.RejectReason;
import com.example.mvno.common.run.ExpectedReport;
import com.example.mvno.common.run.TypeTotals;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import org.roaringbitmap.longlong.LongIterator;
import org.roaringbitmap.longlong.Roaring64Bitmap;

/**
 * Which events arrived how often. Rated events and dead letters are tracked by {@code eventId} in bitmaps; flush events
 * are recognised by msisdn and kept apart. At the end the received ids are compared with the exact set of valid ids from
 * the generator ({@code valid-ids.bin}): lost = expected but never received, unexpected = received but not expected.
 * Usage and cost are summed over the <i>distinct</i> rated events, as an end-to-end check of the rating.
 */
final class EventLedger {

    /** What a rated event was. */
    enum Kind { FIRST, DUPLICATE, FLUSH }

    static final int MAX_LISTED_IDS = 20;

    private final Roaring64Bitmap rated = new Roaring64Bitmap();
    private final Roaring64Bitmap flush = new Roaring64Bitmap();
    private final Roaring64Bitmap deadLetterIds = new Roaring64Bitmap();
    private final Map<EventType, TypeTotals> distinctTotals = new EnumMap<>(EventType.class);
    private final Map<RejectReason, Long> deadLetters = new EnumMap<>(RejectReason.class);
    private long ratedDuplicates;
    private long deadLetterDuplicates;

    EventLedger() {
        for (EventType type : EventType.values()) {
            distinctTotals.put(type, TypeTotals.ZERO);
        }
        for (RejectReason reason : RejectReason.values()) {
            deadLetters.put(reason, 0L);
        }
    }

    Kind onRated(RatedEvent event) {
        if (ControlEvents.isFlush(event.msisdn())) {
            flush.addLong(event.eventId());
            return Kind.FLUSH;
        }
        if (rated.contains(event.eventId())) {
            ratedDuplicates++;
            return Kind.DUPLICATE;
        }
        rated.addLong(event.eventId());
        distinctTotals.merge(event.type(), TypeTotals.ZERO.plus(event), TypeTotals::plus);
        return Kind.FIRST;
    }

    /**
     * Returns true for a duplicate. Malformed payloads have no event id (0): they are only counted, so a duplicate of
     * one shows up as more dead letters of that reason than expected.
     */
    boolean onDeadLetter(DeadLetter deadLetter) {
        long id = deadLetter.eventId();
        if (id != 0 && deadLetterIds.contains(id)) {
            deadLetterDuplicates++;
            return true;
        }
        if (id != 0) {
            deadLetterIds.addLong(id);
        }
        deadLetters.merge(deadLetter.reason(), 1L, Long::sum);
        return false;
    }

    long distinctFlushEvents() {
        return flush.getLongCardinality();
    }

    long distinctRated() {
        return rated.getLongCardinality();
    }

    long ratedDuplicates() {
        return ratedDuplicates;
    }

    /** Result of comparing what arrived with what the generator sent. */
    record Result(
            long expectedValid,
            long receivedDistinct,
            long lost,
            List<Long> firstLostIds,
            long duplicates,
            long unexpected,
            List<Long> firstUnexpectedIds,
            long flushEventsReceived,
            Map<RejectReason, Long> deadLettersExpected,
            Map<RejectReason, Long> deadLettersReceived,
            long deadLetterDuplicates,
            boolean deadLettersMatch,
            TypeTotals expectedTotals,
            TypeTotals receivedDistinctTotals,
            boolean ratingMatches) {
    }

    Result result(Roaring64Bitmap validIds, ExpectedReport expected) {
        Roaring64Bitmap lost = Roaring64Bitmap.andNot(validIds, rated);
        Roaring64Bitmap unexpected = Roaring64Bitmap.andNot(rated, validIds);
        TypeTotals expectedTotals = sum(expected.perType());
        TypeTotals received = sum(distinctTotals);
        Map<RejectReason, Long> expectedDead = new EnumMap<>(expected.rejected());
        return new Result(
                validIds.getLongCardinality(),
                rated.getLongCardinality(),
                lost.getLongCardinality(),
                first(lost),
                ratedDuplicates,
                unexpected.getLongCardinality(),
                first(unexpected),
                flush.getLongCardinality(),
                expectedDead,
                new EnumMap<>(deadLetters),
                deadLetterDuplicates,
                expectedDead.equals(deadLetters),
                expectedTotals,
                received,
                expectedTotals.equals(received));
    }

    static TypeTotals sum(Map<EventType, TypeTotals> perType) {
        return perType.values().stream().reduce(TypeTotals.ZERO, TypeTotals::plus);
    }

    private static List<Long> first(Roaring64Bitmap ids) {
        List<Long> list = new ArrayList<>();
        LongIterator it = ids.getLongIterator();
        while (it.hasNext() && list.size() < MAX_LISTED_IDS) {
            list.add(it.next());
        }
        return list;
    }
}
