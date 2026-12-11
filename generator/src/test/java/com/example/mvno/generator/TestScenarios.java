package com.example.mvno.generator;

import com.example.mvno.generator.scenario.Scenario;
import com.example.mvno.generator.scenario.ScenarioLoader;

/** Small scenarios for tests. */
public final class TestScenarios {

    private TestScenarios() {
    }

    /** A short constant-rate scenario with every feature enabled; {@code extra} is appended to the YAML. */
    public static String yaml(double rate, String duration, double invalidShare) {
        return """
                name: test
                seed: 42
                duration: %s
                warmUp: PT0S
                rate:
                  profile: { type: constant, rate: %s }
                eventMix: { VOICE: 0.3, SMS: 0.4, DATA: 0.3 }
                messageSize:
                  VOICE: { type: fixed, size: 512 }
                  SMS:   { type: uniform, min: 400, max: 640 }
                  DATA:  { type: lognormal, median: 600, sigma: 0.3, min: 400, max: 2048 }
                invalid: { share: %s }
                subscribers: { count: 10000, zipfExponent: 0.6 }
                referenceData: { seed: 7, tariffPlanCount: 20 }
                window: { size: PT60S, allowedLateness: PT5S }
                """.formatted(duration, rate, invalidShare);
    }

    public static Scenario constant(double rate, String duration, double invalidShare) {
        return new ScenarioLoader().parse(yaml(rate, duration, invalidShare));
    }
}
