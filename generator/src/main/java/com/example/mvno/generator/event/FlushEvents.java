package com.example.mvno.generator.event;

import com.example.mvno.common.model.ControlEvents;
import com.example.mvno.common.model.EventType;
import com.example.mvno.common.model.TrafficEvent;
import com.example.mvno.common.reference.ReferenceData;
import com.example.mvno.common.window.TumblingWindows;
import com.example.mvno.common.window.WindowConfig;
import java.util.ArrayList;
import java.util.List;

/**
 * Flush events sent at the end of a run, one per input partition (see {@link ControlEvents}). Their event time
 * lies beyond the end of the window of the newest traffic event plus the allowed lateness, so the watermark of
 * every partition passes the end of every traffic window and all windows close in every variant.
 */
public final class FlushEvents {

    /** Safety margin on top of window end + allowed lateness. */
    static final long MARGIN_MICROS = 1_000_000;

    private FlushEvents() {
    }

    /** A flush event for one partition. */
    public record FlushEvent(int partition, TrafficEvent event) {
    }

    /**
     * Event time of the flush events (whole milliseconds, as Kafka timestamps are milliseconds):
     * end of the window containing {@code maxEventTimeMicros} + allowed lateness + margin.
     */
    public static long flushEventTime(long maxEventTimeMicros, WindowConfig window) {
        TumblingWindows windows = window.windows();
        long lastWindowEnd = windows.windowEnd(windows.windowStart(maxEventTimeMicros));
        long time = lastWindowEnd + window.allowedLatenessMicros() + MARGIN_MICROS;
        return Math.ceilDiv(time, 1_000) * 1_000;
    }

    /** One flush event per partition; event ids {@code firstEventId .. firstEventId + partitions - 1}. */
    public static List<FlushEvent> create(int partitions, long firstEventId, long flushEventTimeMicros) {
        List<FlushEvent> events = new ArrayList<>(partitions);
        for (int p = 0; p < partitions; p++) {
            // scheduledSendTime = eventTime: the validator requires eventTime <= scheduledSendTime; the collector
            // ignores flush events, so their latency is never measured.
            TrafficEvent event = new TrafficEvent(firstEventId + p, EventType.SMS, ControlEvents.FLUSH_MSISDN,
                    ReferenceData.imsiOf(ControlEvents.FLUSH_SUBSCRIBER_INDEX), ControlEvents.FLUSH_CELL_ID,
                    flushEventTimeMicros, flushEventTimeMicros, 0, 0, 1, "");
            events.add(new FlushEvent(p, event));
        }
        return events;
    }
}
