package com.example.mvno.generator;

import com.example.mvno.generator.scenario.Scenario;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Function;

/**
 * Process configuration from environment variables (the scenario file holds everything about the load).
 * Printed at startup.
 *
 * @param spinThreshold the sender parks for all but this last part of a gap and busy-spins for the rest
 * @param startDelay    time between start-up and t0, used to build events ahead and warm up the codec
 * @param sink          {@code kafka} (default) or {@code null}: the null sink acknowledges every event at once and
 *                      sends nothing; only for measuring the generator's own capacity without Kafka
 * @param duration      {@code GEN_DURATION}: overrides the scenario duration (null = from the scenario)
 * @param warmUp        {@code GEN_WARMUP}: overrides the scenario warm-up (null = from the scenario)
 * @param seed          {@code GEN_SEED}: overrides the scenario seed (null = from the scenario)
 *
 * <p>Overrides (these three and a rate scale other than 1) are for development and smoke runs. They are written as
 * {@code overrides} to run-plan.json and expected.json, so a shortened run can never pass for a measurement run.
 */
public record GeneratorConfig(
        Path scenarioFile,
        String bootstrapServers,
        String topic,
        int metricsPort,
        Path outputDir,
        double rateScale,
        Duration spinThreshold,
        Duration startDelay,
        String sink,
        Duration duration,
        Duration warmUp,
        Long seed) {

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
                Double.parseDouble(orDefault(env, "GEN_RATE_SCALE", "1.0")),
                Duration.ofNanos(1_000 * Long.parseLong(env.getOrDefault("GEN_SPIN_THRESHOLD_US", "100"))),
                Duration.ofMillis(Long.parseLong(env.getOrDefault("GEN_START_DELAY_MS", "2000"))),
                env.getOrDefault("GEN_SINK", "kafka"),
                optional(env, "GEN_DURATION", Duration::parse),
                optional(env, "GEN_WARMUP", Duration::parse),
                optional(env, "GEN_SEED", Long::parseLong));
    }

    /** Without run overrides (tests). */
    public GeneratorConfig(Path scenarioFile, String bootstrapServers, String topic, int metricsPort, Path outputDir,
                           double rateScale, Duration spinThreshold, Duration startDelay, String sink) {
        this(scenarioFile, bootstrapServers, topic, metricsPort, outputDir, rateScale, spinThreshold, startDelay, sink,
                null, null, null);
    }

    /** The scenario with the overrides applied (rate scale, duration, warm-up, seed). */
    public Scenario apply(Scenario scenario) {
        Scenario scaled = scenario.withRateScale(rateScale);
        return scaled.withRun(
                duration != null ? duration : scaled.duration(),
                warmUp != null ? warmUp : scaled.warmUp(),
                seed != null ? seed : scaled.seed());
    }

    /** The settings that differ from the scenario file, by environment variable name; empty for a measurement run. */
    public Map<String, String> overrides() {
        Map<String, String> overrides = new TreeMap<>();
        if (rateScale != 1.0) {
            overrides.put("GEN_RATE_SCALE", Double.toString(rateScale));
        }
        if (duration != null) {
            overrides.put("GEN_DURATION", duration.toString());
        }
        if (warmUp != null) {
            overrides.put("GEN_WARMUP", warmUp.toString());
        }
        if (seed != null) {
            overrides.put("GEN_SEED", seed.toString());
        }
        return overrides;
    }

    /** Blank counts as unset (docker compose passes unset variables as empty strings). */
    private static String orDefault(Map<String, String> env, String name, String defaultValue) {
        String value = env.get(name);
        return value == null || value.isBlank() ? defaultValue : value.trim();
    }

    private static <T> T optional(Map<String, String> env, String name, Function<String, T> parse) {
        String value = env.get(name);
        return value == null || value.isBlank() ? null : parse.apply(value.trim());
    }

    public GeneratorConfig {
        if (!sink.equals("kafka") && !sink.equals("null")) {
            throw new IllegalArgumentException("GEN_SINK must be kafka or null, was " + sink);
        }
    }
}
