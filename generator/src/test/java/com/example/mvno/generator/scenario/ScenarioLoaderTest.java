package com.example.mvno.generator.scenario;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.example.mvno.common.config.ProcessingConfig;
import com.example.mvno.common.model.EventType;
import com.example.mvno.common.model.RejectReason;
import com.example.mvno.generator.TestScenarios;
import com.example.mvno.generator.event.SizeDistribution;
import com.example.mvno.generator.rate.RateProfile;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

class ScenarioLoaderTest {

    private final ScenarioLoader loader = new ScenarioLoader();

    static List<Path> scenarioFiles() throws IOException {
        Path dir = Path.of(System.getProperty("mvno.scenarios.dir"));
        try (Stream<Path> files = Files.list(dir)) {
            return files.filter(p -> p.toString().endsWith(".yaml")).sorted().toList();
        }
    }

    @Test
    void allScenarioFilesLoad() throws IOException {
        List<Path> files = scenarioFiles();
        assertThat(files).extracting(p -> p.getFileName().toString()).contains(
                "steady-ramp.yaml", "daily-profile.yaml", "short-bursts.yaml", "sustained-overload.yaml",
                "instance-restart.yaml");
        for (Path file : files) {
            Scenario scenario = loader.load(file);
            assertThat(file.getFileName().toString()).isEqualTo(scenario.name() + ".yaml");
            assertThat(scenario.subscribers().zipfExponent()).isEqualTo(0.6);
            // round trip of the resolved scenario (printed at startup)
            assertThat(loader.parse(loader.toYaml(scenario))).isEqualTo(scenario);
            // the pipelines read the same reference data and windows from the file
            ProcessingConfig processing = ProcessingConfig.fromScenario(file);
            assertThat(processing.referenceData()).isEqualTo(scenario.referenceDataConfig());
            assertThat(processing.window()).isEqualTo(scenario.window());
        }
    }

    @Test
    void parsesAllSectionsAndAppliesDefaults() {
        Scenario s = TestScenarios.constant(1000, "PT10S", 0.01);
        assertThat(s.rate().profile()).isEqualTo(new RateProfile.Constant(1000));
        assertThat(s.rate().mmpp().levels()).hasSize(1);
        assertThat(s.messageSize().get(EventType.SMS)).isEqualTo(new SizeDistribution.Uniform(400, 640));
        assertThat(s.invalid().weights()).containsOnlyKeys(RejectReason.values());
        assertThat(s.eventTimeDelay().max()).isEqualTo(Duration.ofSeconds(1));
        assertThat(s.validity().sendLagPercentile()).isEqualTo(99.9);
        assertThat(s.referenceDataConfig().subscriberCount()).isEqualTo(10_000);
        assertThat(s.run().instances()).isEqualTo(1);
    }

    @Test
    void rejectsUnknownKeys() {
        String yaml = TestScenarios.yaml(1000, "PT10S", 0) + "durration: PT1S\n";
        assertThatThrownBy(() -> loader.parse(yaml)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("durration");
    }

    @Test
    void rejectsInvalidValuesWithClearMessage() {
        String badMix = TestScenarios.yaml(1000, "PT10S", 0).replace("VOICE: 0.3, SMS: 0.4", "VOICE: 0.5, SMS: 0.4");
        assertThatThrownBy(() -> loader.parse(badMix)).hasMessageContaining("eventMix shares must sum to 1");

        String lateEvents = TestScenarios.yaml(1000, "PT10S", 0) + "eventTimeDelay: { min: PT0S, max: PT6S }\n";
        assertThatThrownBy(() -> loader.parse(lateEvents)).hasMessageContaining("no late events");

        String badRate = TestScenarios.yaml(0, "PT10S", 0);
        assertThatThrownBy(() -> loader.parse(badRate)).hasMessageContaining("constant rate must be > 0");
    }

    @Test
    void rateScaleMultipliesTheProfile() {
        Scenario s = TestScenarios.constant(1000, "PT10S", 0).withRateScale(2.5);
        assertThat(s.rate().profile().maxRate()).isEqualTo(2500);
    }
}
