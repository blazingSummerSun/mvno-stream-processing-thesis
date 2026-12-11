package com.example.mvno.generator.expected;

import com.example.mvno.common.model.EventType;
import com.example.mvno.common.model.RatedEvent;
import com.example.mvno.common.model.RejectReason;
import com.example.mvno.common.process.EventProcessor;
import com.example.mvno.common.process.ProcessingResult;
import com.example.mvno.generator.event.EventFactory.GeneratedEvent;
import com.example.mvno.generator.event.FlushEvents.FlushEvent;
import java.util.Collections;
import java.util.EnumMap;
import java.util.Map;

/**
 * Expected pipeline results, computed by running every generated payload through the same
 * {@link EventProcessor} the pipelines use. Flush events are checked (they must be rated) but not counted.
 * Not thread-safe: written by the event-building thread, read after it has been joined.
 */
public final class ExpectedTotals {

    /** Totals of the valid events of one type. */
    public record TypeTotals(long events, long durationSec, long bytes, long smsCount, long costMicros) {
        TypeTotals plus(RatedEvent e) {
            return new TypeTotals(events + 1, durationSec + e.durationSec(), bytes + e.bytes(),
                    smsCount + e.smsCount(), costMicros + e.costMicros());
        }
    }

    private final EventProcessor processor;
    private final long[] eventsPerPartition;
    private final Map<RejectReason, Long> rejected = new EnumMap<>(RejectReason.class);
    private final Map<EventType, TypeTotals> perType = new EnumMap<>(EventType.class);
    private long trafficEvents;
    private long validEvents;
    private long totalCostMicros;
    private long firstEventId;
    private long lastEventId;
    private long maxEventTimeMicros = Long.MIN_VALUE;
    private long rejectMismatches;
    private long flushEvents;
    private long flushFirstEventId;
    private long flushEventTimeMicros;

    public ExpectedTotals(EventProcessor processor, int partitions) {
        this.processor = processor;
        this.eventsPerPartition = new long[partitions];
        for (RejectReason reason : RejectReason.values()) {
            rejected.put(reason, 0L);
        }
        for (EventType type : EventType.values()) {
            perType.put(type, new TypeTotals(0, 0, 0, 0, 0));
        }
    }

    public void addTraffic(GeneratedEvent event, int partition) {
        if (trafficEvents == 0) {
            firstEventId = event.eventId();
        }
        trafficEvents++;
        lastEventId = event.eventId();
        eventsPerPartition[partition]++;
        maxEventTimeMicros = Math.max(maxEventTimeMicros, event.eventTimeMicros());
        switch (processor.process(event.payload())) {
            case ProcessingResult.Rated(RatedEvent rated) -> {
                validEvents++;
                totalCostMicros += rated.costMicros();
                perType.put(rated.type(), perType.get(rated.type()).plus(rated));
                if (event.intendedReject() != null) {
                    rejectMismatches++;
                }
            }
            case ProcessingResult.Rejected(var deadLetter) -> {
                rejected.merge(deadLetter.reason(), 1L, Long::sum);
                if (deadLetter.reason() != event.intendedReject()) {
                    rejectMismatches++;
                }
            }
        }
    }

    public void addFlush(FlushEvent flush, byte[] payload) {
        if (!(processor.process(payload) instanceof ProcessingResult.Rated)) {
            throw new IllegalStateException("flush event is not valid: " + flush);
        }
        if (flushEvents == 0) {
            flushFirstEventId = flush.event().eventId();
        }
        flushEvents++;
        flushEventTimeMicros = flush.event().eventTime();
    }

    public long trafficEvents() {
        return trafficEvents;
    }

    public long validEvents() {
        return validEvents;
    }

    public long totalCostMicros() {
        return totalCostMicros;
    }

    public long firstEventId() {
        return firstEventId;
    }

    public long lastEventId() {
        return lastEventId;
    }

    public long maxEventTimeMicros() {
        return maxEventTimeMicros;
    }

    /** Events whose actual processing result differs from the defect built into them (should be 0). */
    public long rejectMismatches() {
        return rejectMismatches;
    }

    public Map<RejectReason, Long> rejected() {
        return Collections.unmodifiableMap(new EnumMap<>(rejected));
    }

    public Map<EventType, TypeTotals> perType() {
        return Collections.unmodifiableMap(new EnumMap<>(perType));
    }

    public long[] eventsPerPartition() {
        return eventsPerPartition.clone();
    }

    public long flushEvents() {
        return flushEvents;
    }

    public long flushFirstEventId() {
        return flushFirstEventId;
    }

    public long flushEventTimeMicros() {
        return flushEventTimeMicros;
    }
}
