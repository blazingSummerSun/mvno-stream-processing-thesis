package com.example.mvno.pipeline.vthreads;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class VthreadsConfigTest {
    @Test
    void usesOnePollLimitForTheWholeInstance() {
        var defaults = VthreadsConfig.fromEnv(Map.of("PIPELINE_SCENARIO", "scenario.yaml"));
        assertThat(defaults.maxPollRecords()).isEqualTo(500);
        var config = VthreadsConfig.fromEnv(Map.of("PIPELINE_SCENARIO", "scenario.yaml",
                "PIPELINE_MAX_POLL_RECORDS", "17"));
        assertThat(VirtualThreadsPipelineMain.consumerConfig(config))
                .containsEntry(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 17)
                .containsEntry(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
    }

    @ParameterizedTest
    @ValueSource(strings = {"0", "-1", "unbounded"})
    void rejectsInvalidLimits(String limit) {
        assertThatThrownBy(() -> VthreadsConfig.fromEnv(Map.of("PIPELINE_SCENARIO", "scenario.yaml",
                "PIPELINE_MAX_POLL_RECORDS", limit))).isInstanceOf(IllegalArgumentException.class);
    }
}
