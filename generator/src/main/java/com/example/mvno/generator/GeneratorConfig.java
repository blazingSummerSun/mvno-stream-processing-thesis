package com.example.mvno.generator;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Map;

/**
 * Process configuration from environment variables (the scenario file holds everything about the load).
 * Printed at startup.
 *
 * @param spinThreshold the sender parks for all but this last part of a gap and busy-spins for the rest
 * @param startDelay    time between start-up and t0, used to build events ahead and warm up the codec
 */
public record GeneratorConfig(
        Path scenarioFile,
        String bootstrapServers,
        String topic,
        int metricsPort,
        Path outputDir,
        double rateScale,
        Duration spinThreshold,
        Duration startDelay) {

    /** Reads {@code GEN_*} / {@code KAFKA_BOOTSTRAP_SERVERS}; the scenario may also be the first argument. */
    public static GeneratorConfig fromEnv(Map<String, String> env, String[] args) {
        String scenario = args.length > 0 ? args[0] : env.get("GEN_SCENARIO");
        if (scenario == null || scenario.isBlank()) {
            throw new IllegalArgumentException("Scenario file required: GEN_SCENARIO or first argument");
        }
        Path scenarioFile = Path.of(scenario);
        String name = scenarioFile.getFileName().toString().replaceFirst("\\.ya?ml$", "");
        String timestamp = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss").withZone(ZoneOffset.UTC)
                .format(Instant.now());
        return new GeneratorConfig(
                scenarioFile,
                env.getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094"),
                env.getOrDefault("GEN_TOPIC", "cdr-events"),
                Integer.parseInt(env.getOrDefault("GEN_METRICS_PORT", "8080")),
                Path.of(env.getOrDefault("GEN_OUTPUT_DIR", "results/generator/" + name + "-" + timestamp)),
                Double.parseDouble(env.getOrDefault("GEN_RATE_SCALE", "1.0")),
                Duration.ofNanos(1_000 * Long.parseLong(env.getOrDefault("GEN_SPIN_THRESHOLD_US", "100"))),
                Duration.ofMillis(Long.parseLong(env.getOrDefault("GEN_START_DELAY_MS", "2000"))));
    }
}
