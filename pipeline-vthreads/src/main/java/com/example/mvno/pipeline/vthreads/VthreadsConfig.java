package com.example.mvno.pipeline.vthreads;

import java.nio.file.Path;
import java.util.Map;

/**
 * Configuration from environment variables; printed at startup. Defaults in brackets.
 *
 * @param scenarioFile {@code PIPELINE_SCENARIO} (required): the same scenario file as the generator; reference data
 *                     is read from it ({@code ProcessingConfig})
 * @param groupId      {@code PIPELINE_GROUP_ID} [pipeline-vthreads]
 * @param maxPollRecords {@code PIPELINE_MAX_POLL_RECORDS} [500] across all partitions per poll
 * @param metricsPort  {@code PIPELINE_METRICS_PORT} [8080]
 */
public record VthreadsConfig(
        String bootstrapServers,
        Path scenarioFile,
        String groupId,
        String inputTopic,
        String ratedTopic,
        String deadLetterTopic,
        String aggregatesTopic,
        int maxPollRecords,
        int metricsPort) {

    public VthreadsConfig {
        if (maxPollRecords < 1) {
            throw new IllegalArgumentException("PIPELINE_MAX_POLL_RECORDS must be positive");
        }
    }

    public static VthreadsConfig fromEnv(Map<String, String> env) {
        String scenario = env.get("PIPELINE_SCENARIO");
        if (scenario == null || scenario.isBlank()) {
            throw new IllegalArgumentException("PIPELINE_SCENARIO is required");
        }
        return new VthreadsConfig(
                env.getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094"),
                Path.of(scenario),
                env.getOrDefault("PIPELINE_GROUP_ID", "pipeline-vthreads"),
                env.getOrDefault("PIPELINE_INPUT_TOPIC", "cdr-events"),
                env.getOrDefault("PIPELINE_RATED_TOPIC", "rated-events"),
                env.getOrDefault("PIPELINE_DEAD_LETTER_TOPIC", "dead-letter"),
                env.getOrDefault("PIPELINE_AGGREGATES_TOPIC", "usage-aggregates"),
                Integer.parseInt(env.getOrDefault("PIPELINE_MAX_POLL_RECORDS", "500")),
                Integer.parseInt(env.getOrDefault("PIPELINE_METRICS_PORT", "8080")));
    }
}
