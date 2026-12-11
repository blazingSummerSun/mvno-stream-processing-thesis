package com.example.mvno.baseline;

import java.nio.file.Path;
import java.util.Map;

/**
 * Configuration from environment variables; printed at startup. Defaults in brackets.
 *
 * @param scenarioFile {@code PIPELINE_SCENARIO} (required): the same scenario file as the generator; reference data
 *                     is read from it ({@code ProcessingConfig})
 * @param groupId      {@code PIPELINE_GROUP_ID} [pipeline-baseline]
 * @param metricsPort  {@code PIPELINE_METRICS_PORT} [8080]
 */
public record BaselineConfig(
        String bootstrapServers,
        Path scenarioFile,
        String groupId,
        String inputTopic,
        String ratedTopic,
        String deadLetterTopic,
        int metricsPort) {

    public static BaselineConfig fromEnv(Map<String, String> env) {
        String scenario = env.get("PIPELINE_SCENARIO");
        if (scenario == null || scenario.isBlank()) {
            throw new IllegalArgumentException("PIPELINE_SCENARIO is required");
        }
        return new BaselineConfig(
                env.getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094"),
                Path.of(scenario),
                env.getOrDefault("PIPELINE_GROUP_ID", "pipeline-baseline"),
                env.getOrDefault("PIPELINE_INPUT_TOPIC", "cdr-events"),
                env.getOrDefault("PIPELINE_RATED_TOPIC", "rated-events"),
                env.getOrDefault("PIPELINE_DEAD_LETTER_TOPIC", "dead-letter"),
                Integer.parseInt(env.getOrDefault("PIPELINE_METRICS_PORT", "8080")));
    }
}
