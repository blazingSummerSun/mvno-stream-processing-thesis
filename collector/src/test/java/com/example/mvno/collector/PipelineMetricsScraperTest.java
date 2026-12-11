package com.example.mvno.collector;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class PipelineMetricsScraperTest {

    @Test
    void sumsAllSeriesOfTheLateDroppedCounter() {
        String text = """
                # HELP pipeline_late_events_dropped_total
                # TYPE pipeline_late_events_dropped_total counter
                pipeline_late_events_dropped_total{partition="0"} 3.0
                pipeline_late_events_dropped_total{partition="1"} 4.0
                pipeline_late_events_dropped_totalx 100.0
                jvm_threads_live_threads 30.0
                """;
        assertThat(PipelineMetricsScraper.sum(text)).isEqualTo(7.0);
        assertThat(PipelineMetricsScraper.sum("pipeline_late_events_dropped_total 0.0\n")).isEqualTo(0.0);
        assertThat(PipelineMetricsScraper.sum("jvm_threads_live_threads 30.0\n")).isNull();
    }
}
