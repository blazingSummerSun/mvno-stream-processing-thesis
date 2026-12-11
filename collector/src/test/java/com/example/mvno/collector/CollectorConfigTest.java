package com.example.mvno.collector;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;

class CollectorConfigTest {

    @Test
    void identityFromTheRunDirectoryAndDefaults() {
        CollectorConfig c = CollectorConfig.fromEnv(Map.of("COLLECTOR_RUN_DIR", "/results/short-bursts/baseline/r01"));
        assertThat(c.scenario()).isEqualTo("short-bursts");
        assertThat(c.variant()).isEqualTo("baseline");
        assertThat(c.runId()).isEqualTo("r01");
        assertThat(c.recovery()).isEqualTo(CollectorConfig.RecoveryConfig.DEFAULT);
        assertThat(c.validity()).isEqualTo(CollectorConfig.ValidityConfig.DEFAULT);
        assertThat(c.pipelineMetricsUrls()).isEmpty();
        assertThat(c.expectAggregates()).isTrue();
    }

    @Test
    void overridesAndValidation() {
        CollectorConfig c = CollectorConfig.fromEnv(Map.of("COLLECTOR_RUN_DIR", "x/y/z",
                "COLLECTOR_PIPELINE_METRICS_URLS", "http://a:8080/metrics, http://b:8080/metrics",
                "COLLECTOR_MAX_BEHIND_TIME", "PT0.2S", "COLLECTOR_EXPECT_AGGREGATES", "false"));
        assertThat(c.pipelineMetricsUrls()).containsExactly("http://a:8080/metrics", "http://b:8080/metrics");
        assertThat(c.validity().maxBehindTime()).isEqualTo(Duration.ofMillis(200));
        assertThat(c.expectAggregates()).isFalse();
        assertThatThrownBy(() -> CollectorConfig.fromEnv(Map.of())).hasMessageContaining("COLLECTOR_RUN_DIR");
        assertThatThrownBy(() -> CollectorConfig.fromEnv(Map.of("COLLECTOR_RUN_DIR", "x",
                "COLLECTOR_RECOVERY_BASELINE", "mean"))).hasMessageContaining("pre-burst");
    }
}
