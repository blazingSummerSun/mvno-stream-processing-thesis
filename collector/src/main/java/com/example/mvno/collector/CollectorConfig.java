package com.example.mvno.collector;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/**
 * Collector configuration from environment variables; printed at startup. Defaults in brackets.
 *
 * @param runDir                 {@code COLLECTOR_RUN_DIR} (required): {@code results/<scenario>/<variant>/<run>/}; the
 *                               generator writes its run files there, the collector its results
 * @param scenario               {@code COLLECTOR_SCENARIO} [from runDir]
 * @param variant                {@code COLLECTOR_VARIANT} [from runDir]
 * @param runId                  {@code COLLECTOR_RUN_ID} [from runDir]
 * @param gitCommit              {@code GIT_COMMIT} [unknown], set by the run script (the container has no .git)
 * @param planWait               {@code COLLECTOR_PLAN_WAIT} [PT10M]: how long to wait for run-plan.json
 * @param quietPeriod            {@code COLLECTOR_QUIET_PERIOD} [PT10S]: after all flush events, stop when nothing
 *                               arrived for this long
 * @param timeout                {@code COLLECTOR_TIMEOUT} [PT2H]: hard limit of the whole run
 * @param idleTimeout            {@code COLLECTOR_IDLE_TIMEOUT} [PT2M]: stop when nothing arrived for this long
 *                               (pipeline dead); the run is then incomplete
 * @param expectedWait           {@code COLLECTOR_EXPECTED_WAIT} [PT60S]: how long to wait for expected.json at the end
 * @param expectAggregates       {@code COLLECTOR_EXPECT_AGGREGATES} [true]; false for pipelines without windows
 * @param pipelineMetricsUrls    {@code COLLECTOR_PIPELINE_METRICS_URLS} [none]: comma-separated /metrics URLs of the
 *                               pipeline instances, scraped at the end for the late-dropped counter
 * @param recovery               recovery-time definition, see {@link RecoveryConfig}
 * @param validity               the collector's own validity rule, see {@link ValidityConfig}
 */
public record CollectorConfig(
        String bootstrapServers,
        Path runDir,
        String scenario,
        String variant,
        String runId,
        String gitCommit,
        String inputTopic,
        String ratedTopic,
        String aggregatesTopic,
        String deadLetterTopic,
        int metricsPort,
        Duration planWait,
        Duration quietPeriod,
        Duration timeout,
        Duration idleTimeout,
        Duration expectedWait,
        boolean expectAggregates,
        List<String> pipelineMetricsUrls,
        RecoveryConfig recovery,
        ValidityConfig validity) {

    /**
     * Recovery time = time from a reference point (end of a burst, a restart) until the 1-s p99 latency stays below
     * {@code factor} x baseline p99 for {@code hold}.
     *
     * @param factor   {@code COLLECTOR_RECOVERY_FACTOR} [1.2]
     * @param hold     {@code COLLECTOR_RECOVERY_HOLD} [PT10S], whole seconds
     * @param baseline {@code COLLECTOR_RECOVERY_BASELINE} [pre-burst]: {@code pre-burst} = median of the 1-s p99 in
     *                 base-level seconds after warm-up and before the first burst; {@code base-level} = the same over
     *                 all base-level seconds after warm-up; {@code fixed:<ms>} = a given value
     */
    public record RecoveryConfig(double factor, Duration hold, String baseline) {
        public static final RecoveryConfig DEFAULT = new RecoveryConfig(1.2, Duration.ofSeconds(10), "pre-burst");

        public RecoveryConfig {
            if (factor <= 1.0) {
                throw new IllegalArgumentException("COLLECTOR_RECOVERY_FACTOR must be > 1");
            }
            if (hold.toMillis() < 1000 || hold.toMillis() % 1000 != 0) {
                throw new IllegalArgumentException("COLLECTOR_RECOVERY_HOLD must be whole seconds >= 1");
            }
            if (!baseline.equals("pre-burst") && !baseline.equals("base-level") && !baseline.matches("fixed:\\d+(\\.\\d+)?")) {
                throw new IllegalArgumentException("COLLECTOR_RECOVERY_BASELINE must be pre-burst, base-level or fixed:<ms>");
            }
        }
    }

    /**
     * The collector is a measuring instrument: a run is invalid if it fell behind (then part of the measured latency
     * would be its own). Checked every second after warm-up, see {@link CollectorValidity}.
     *
     * @param maxBehindTime          {@code COLLECTOR_MAX_BEHIND_TIME} [PT0.05S]: records behind / input rate
     * @param minRateForTime         {@code COLLECTOR_MIN_RATE_FOR_TIME} [100 records/s]: below this input rate the
     *                               absolute limit applies instead (no division by a rate near 0)
     * @param maxRecordsBehindLowRate {@code COLLECTOR_MAX_RECORDS_BEHIND_LOW_RATE} [100]
     * @param batchTimePercentile    {@code COLLECTOR_MAX_BATCH_TIME_PERCENTILE} [99.9]
     * @param maxBatchTime           {@code COLLECTOR_MAX_BATCH_TIME} [PT0.1S]: processing time of one poll batch
     */
    public record ValidityConfig(Duration maxBehindTime, double minRateForTime, long maxRecordsBehindLowRate,
                                 double batchTimePercentile, Duration maxBatchTime) {
        public static final ValidityConfig DEFAULT =
                new ValidityConfig(Duration.ofMillis(50), 100, 100, 99.9, Duration.ofMillis(100));
    }

    public static CollectorConfig fromEnv(Map<String, String> env) {
        String dir = env.get("COLLECTOR_RUN_DIR");
        if (dir == null || dir.isBlank()) {
            throw new IllegalArgumentException("COLLECTOR_RUN_DIR is required");
        }
        Path runDir = Path.of(dir);
        Path abs = runDir.toAbsolutePath().normalize();
        int n = abs.getNameCount();
        String runId = n >= 1 ? abs.getName(n - 1).toString() : "run";
        String variant = n >= 2 ? abs.getName(n - 2).toString() : "unknown";
        String scenario = n >= 3 ? abs.getName(n - 3).toString() : "unknown";
        String urls = env.getOrDefault("COLLECTOR_PIPELINE_METRICS_URLS", "");
        return new CollectorConfig(
                env.getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094"),
                runDir,
                env.getOrDefault("COLLECTOR_SCENARIO", scenario),
                env.getOrDefault("COLLECTOR_VARIANT", variant),
                env.getOrDefault("COLLECTOR_RUN_ID", runId),
                env.getOrDefault("GIT_COMMIT", "unknown"),
                env.getOrDefault("COLLECTOR_INPUT_TOPIC", "cdr-events"),
                env.getOrDefault("COLLECTOR_RATED_TOPIC", "rated-events"),
                env.getOrDefault("COLLECTOR_AGGREGATES_TOPIC", "usage-aggregates"),
                env.getOrDefault("COLLECTOR_DEAD_LETTER_TOPIC", "dead-letter"),
                Integer.parseInt(env.getOrDefault("COLLECTOR_METRICS_PORT", "8080")),
                duration(env, "COLLECTOR_PLAN_WAIT", "PT10M"),
                duration(env, "COLLECTOR_QUIET_PERIOD", "PT10S"),
                duration(env, "COLLECTOR_TIMEOUT", "PT2H"),
                duration(env, "COLLECTOR_IDLE_TIMEOUT", "PT2M"),
                duration(env, "COLLECTOR_EXPECTED_WAIT", "PT60S"),
                Boolean.parseBoolean(env.getOrDefault("COLLECTOR_EXPECT_AGGREGATES", "true")),
                Arrays.stream(urls.split(",")).map(String::trim).filter(s -> !s.isEmpty()).toList(),
                new RecoveryConfig(
                        number(env, "COLLECTOR_RECOVERY_FACTOR", "1.2", Double::parseDouble),
                        duration(env, "COLLECTOR_RECOVERY_HOLD", "PT10S"),
                        env.getOrDefault("COLLECTOR_RECOVERY_BASELINE", "pre-burst")),
                new ValidityConfig(
                        duration(env, "COLLECTOR_MAX_BEHIND_TIME", "PT0.05S"),
                        number(env, "COLLECTOR_MIN_RATE_FOR_TIME", "100", Double::parseDouble),
                        number(env, "COLLECTOR_MAX_RECORDS_BEHIND_LOW_RATE", "100", Long::parseLong),
                        number(env, "COLLECTOR_MAX_BATCH_TIME_PERCENTILE", "99.9", Double::parseDouble),
                        duration(env, "COLLECTOR_MAX_BATCH_TIME", "PT0.1S")));
    }

    private static Duration duration(Map<String, String> env, String name, String defaultValue) {
        return Duration.parse(env.getOrDefault(name, defaultValue));
    }

    private static <T> T number(Map<String, String> env, String name, String defaultValue, Function<String, T> parse) {
        return parse.apply(env.getOrDefault(name, defaultValue));
    }
}
