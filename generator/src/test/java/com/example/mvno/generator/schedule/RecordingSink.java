package com.example.mvno.generator.schedule;

import com.example.mvno.generator.metrics.GeneratorMetrics;
import java.util.ArrayList;
import java.util.List;

/** Test sink: records each event with the System.nanoTime() of the send call and acknowledges at once. */
public class RecordingSink implements EventSink {

    public record Sent(PlannedEvent event, long nanoTime) {
    }

    private final GeneratorMetrics metrics;
    public final List<Sent> sent = new ArrayList<>();

    public RecordingSink(GeneratorMetrics metrics) {
        this.metrics = metrics;
    }

    @Override
    public void send(PlannedEvent event) {
        sent.add(new Sent(event, System.nanoTime()));
        if (metrics != null) {
            metrics.acked();
        }
    }

    @Override
    public void flush() {
    }

    @Override
    public void close() {
    }
}
