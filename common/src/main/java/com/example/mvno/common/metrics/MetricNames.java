package com.example.mvno.common.metrics;

/**
 * Metric names that must be identical in all variants (Micrometer dot notation; Prometheus adds
 * {@code _total} to counters, e.g. {@code pipeline_late_events_dropped_total}).
 */
public final class MetricNames {

    /** Counter: rated events not added to any window aggregate because their window was already closed. */
    public static final String LATE_EVENTS_DROPPED = "pipeline.late.events.dropped";

    private MetricNames() {
    }
}
