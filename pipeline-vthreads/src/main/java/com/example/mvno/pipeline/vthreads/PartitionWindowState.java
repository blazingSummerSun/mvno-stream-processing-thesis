package com.example.mvno.pipeline.vthreads;

import com.example.mvno.common.model.RatedEvent;
import com.example.mvno.common.model.UsageAggregate;
import com.example.mvno.common.window.TumblingWindows;
import com.example.mvno.common.window.UsageAggregator;
import com.example.mvno.common.window.WatermarkTracker;
import com.example.mvno.common.window.WindowConfig;
import java.util.HashMap;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Consumer;

/** Owned by one partition task at a time, retained across poll batches. */
final class PartitionWindowState {
    private final WatermarkTracker watermark;
    private final TumblingWindows windows;
    private final UsageAggregator aggregator;
    private final TreeMap<Long, Map<String, UsageAggregate>> byEnd = new TreeMap<>();

    PartitionWindowState(WindowConfig config) {
        watermark = new WatermarkTracker(config);
        windows = config.windows();
        aggregator = new UsageAggregator(windows);
    }

    /** Returns false for a late event. Emit only windows closed by event time, including on flush. */
    boolean add(RatedEvent event, Consumer<UsageAggregate> emit) {
        watermark.observe(event.eventTime());
        while (!byEnd.isEmpty() && watermark.isWindowClosed(byEnd.firstKey())) {
            byEnd.pollFirstEntry().getValue().values().forEach(emit);
        }
        if (watermark.isLate(event.eventTime())) {
            return false;
        }
        long end = windows.windowEnd(windows.windowStart(event.eventTime()));
        var subscribers = byEnd.computeIfAbsent(end, ignored -> new HashMap<>());
        subscribers.compute(event.msisdn(), (key, previous) ->
                aggregator.add(previous == null ? aggregator.initial() : previous, event));
        return true;
    }
}
