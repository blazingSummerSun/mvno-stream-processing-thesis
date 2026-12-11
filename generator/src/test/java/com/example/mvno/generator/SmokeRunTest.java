package com.example.mvno.generator;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.mvno.generator.rate.MmppPath;
import com.example.mvno.generator.scenario.Scenario;
import com.example.mvno.generator.scenario.ScenarioLoader;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

/**
 * Pins the smoke run of {@code scripts/run-smoke.sh}: its seed, duration and warm-up must give exactly one complete
 * burst after the warm-up, with base-level time before it (baseline p99) and after it (recovery). The settings are
 * read from the script itself, so the script cannot drift from what this test checks.
 */
class SmokeRunTest {

    private static final Pattern SETTING = Pattern.compile("^SMOKE_(SEED|DURATION|WARMUP)=(\\S+)$", Pattern.MULTILINE);

    @Test
    void smokeSeedGivesOneCompleteBurstAfterWarmUp() throws IOException {
        Path root = Path.of(System.getProperty("mvno.root.dir"));
        Map<String, String> settings = new HashMap<>();
        Matcher m = SETTING.matcher(Files.readString(root.resolve("scripts/run-smoke.sh")));
        while (m.find()) {
            settings.put(m.group(1), m.group(2));
        }
        assertThat(settings).containsKeys("SEED", "DURATION", "WARMUP");

        Scenario scenario = new ScenarioLoader().load(root.resolve("scenarios/short-bursts.yaml")).withRun(
                Duration.parse(settings.get("DURATION")), Duration.parse(settings.get("WARMUP")),
                Long.parseLong(settings.get("SEED")));
        // the MMPP stream is the first split of the seed, as in Generator.run
        MmppPath path = MmppPath.generate(scenario.rate().mmpp(), scenario.duration().toNanos(),
                new SplittableRandom(scenario.seed()).split());

        assertThat(path.segmentCount()).as("base, burst, base").isEqualTo(3);
        long warmUpEnd = scenario.warmUp().toNanos();
        long end = scenario.duration().toNanos();
        assertThat(path.level(0)).isZero();
        assertThat(path.level(1)).isPositive();
        assertThat(path.level(2)).isZero();
        assertThat(path.segmentStart(1) - warmUpEnd).as("baseline after warm-up").isGreaterThan(20_000_000_000L);
        assertThat(path.segmentEnd(1) - path.segmentStart(1)).as("burst length").isGreaterThan(10_000_000_000L);
        assertThat(end - path.segmentEnd(1)).as("time to recover").isGreaterThan(30_000_000_000L);
    }
}
