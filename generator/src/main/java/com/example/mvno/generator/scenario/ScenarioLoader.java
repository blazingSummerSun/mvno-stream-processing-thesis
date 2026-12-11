package com.example.mvno.generator.scenario;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.dataformat.yaml.YAMLMapper;

/** Reads and validates scenario files (YAML). Unknown keys are errors, so that typos do not go unnoticed. */
public final class ScenarioLoader {

    private final YAMLMapper mapper = YAMLMapper.builder()
            .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
            .build();

    public Scenario load(Path file) {
        try (InputStream in = Files.newInputStream(file)) {
            return mapper.readValue(in, Scenario.class);
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot read scenario " + file, e);
        } catch (JacksonException e) {
            throw new IllegalArgumentException("Invalid scenario " + file + ": " + rootMessage(e), e);
        }
    }

    public Scenario parse(String yaml) {
        try {
            return mapper.readValue(yaml, Scenario.class);
        } catch (JacksonException e) {
            throw new IllegalArgumentException("Invalid scenario: " + rootMessage(e), e);
        }
    }

    /** The fully resolved scenario (with defaults) as YAML, printed at startup. */
    public String toYaml(Scenario scenario) {
        return mapper.writeValueAsString(scenario);
    }

    /** Validation errors from record constructors arrive wrapped; report the original message and the path. */
    private static String rootMessage(JacksonException e) {
        Throwable cause = e;
        while (cause.getCause() != null && cause.getCause() != cause) {
            cause = cause.getCause();
        }
        String where = e.getPathReference();
        String message = cause instanceof IllegalArgumentException || cause instanceof NullPointerException
                ? cause.getMessage() : e.getOriginalMessage();
        return where == null ? message : message + " (at " + where + ")";
    }
}
