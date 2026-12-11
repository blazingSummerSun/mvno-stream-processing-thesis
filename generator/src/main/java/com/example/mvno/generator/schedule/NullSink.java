package com.example.mvno.generator.schedule;

import com.example.mvno.generator.metrics.GeneratorMetrics;

/**
 * Sends nothing and acknowledges every event at once. Only for measuring the generator's own capacity
 * ({@code GEN_SINK=null}); a run with it never feeds a pipeline.
 */
public final class NullSink implements EventSink {

    private final GeneratorMetrics metrics;

    public NullSink(GeneratorMetrics metrics) {
        this.metrics = metrics;
    }

    @Override
    public void send(PlannedEvent event) {
        metrics.acked();
    }

    @Override
    public void flush() {
    }

    @Override
    public void close() {
    }
}
