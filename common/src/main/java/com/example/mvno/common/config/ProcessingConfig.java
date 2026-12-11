package com.example.mvno.common.config;

import com.example.mvno.common.reference.PeakHours;
import com.example.mvno.common.reference.ReferenceDataConfig;
import com.example.mvno.common.window.WindowConfig;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Objects;
import tools.jackson.databind.JsonNode;
import tools.jackson.dataformat.yaml.YAMLMapper;

/**
 * The part of a scenario file that the pipelines need: reference data and window settings. Pipelines read it from the
 * <b>same scenario file</b> as the generator, so the two can never use different reference data. Only these sections
 * are read ({@code subscribers.count}, {@code referenceData}, {@code window}); the generator validates the whole file.
 */
public record ProcessingConfig(ReferenceDataConfig referenceData, WindowConfig window) {

    private static final YAMLMapper MAPPER = YAMLMapper.builder().build();

    public ProcessingConfig {
        Objects.requireNonNull(referenceData, "referenceData");
        Objects.requireNonNull(window, "window");
    }

    public static ProcessingConfig fromScenario(Path file) {
        try {
            return parse(Files.readString(file));
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot read scenario " + file, e);
        }
    }

    public static ProcessingConfig parse(String yaml) {
        JsonNode root = MAPPER.readTree(yaml);
        JsonNode ref = required(root, "referenceData");
        JsonNode peak = ref.get("peakHours");
        ReferenceDataConfig referenceData = new ReferenceDataConfig(
                required(ref, "seed").asLong(),
                required(required(root, "subscribers"), "count").asInt(),
                required(ref, "tariffPlanCount").asInt(),
                peak == null || peak.isNull() ? PeakHours.DEFAULT : MAPPER.treeToValue(peak, PeakHours.class));
        WindowConfig window = MAPPER.treeToValue(required(root, "window"), WindowConfig.class);
        return new ProcessingConfig(referenceData, window);
    }

    private static JsonNode required(JsonNode node, String field) {
        JsonNode value = node.get(field);
        if (value == null || value.isNull()) {
            throw new IllegalArgumentException("scenario: " + field + " is required");
        }
        return value;
    }
}
