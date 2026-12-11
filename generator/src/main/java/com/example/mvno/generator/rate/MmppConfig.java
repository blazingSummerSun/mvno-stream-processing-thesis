package com.example.mvno.generator.rate;

import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Markov-modulated Poisson process parameters: rate levels (multipliers of the rate profile) and the transition
 * rates of the continuous-time Markov chain between them, {@code transitionRates[from][to]} per second. The time
 * spent in level i is exponential with rate sum_j q_ij; the next level is j with probability q_ij / sum_j q_ij.
 * The run starts in the first level.
 */
public record MmppConfig(List<Level> levels, Map<String, Map<String, Double>> transitionRates) {

    /** One level: a name (for logs and metrics) and the multiplier applied to the rate profile. */
    public record Level(String name, double multiplier) {
        public Level {
            if (name == null || name.isBlank()) {
                throw new IllegalArgumentException("MMPP level name is required");
            }
            if (!(multiplier >= 0) || Double.isInfinite(multiplier)) {
                throw new IllegalArgumentException("MMPP level multiplier must be >= 0");
            }
        }
    }

    /** A single level with multiplier 1: the profile alone. */
    public static final MmppConfig NONE = new MmppConfig(List.of(new Level("normal", 1.0)), Map.of());

    public MmppConfig {
        if (levels == null || levels.isEmpty()) {
            throw new IllegalArgumentException("MMPP needs at least one level");
        }
        levels = List.copyOf(levels);
        transitionRates = transitionRates == null ? Map.of() : copy(transitionRates);
        Set<String> names = new HashSet<>();
        for (Level level : levels) {
            if (!names.add(level.name())) {
                throw new IllegalArgumentException("duplicate MMPP level " + level.name());
            }
        }
        if (levels.stream().allMatch(l -> l.multiplier() == 0)) {
            throw new IllegalArgumentException("at least one MMPP level must have a multiplier > 0");
        }
        for (var from : transitionRates.entrySet()) {
            requireLevel(names, from.getKey());
            for (var to : from.getValue().entrySet()) {
                requireLevel(names, to.getKey());
                if (to.getKey().equals(from.getKey())) {
                    throw new IllegalArgumentException("MMPP self-transition " + from.getKey());
                }
                if (to.getValue() == null || !(to.getValue() >= 0) || to.getValue().isInfinite()) {
                    throw new IllegalArgumentException("MMPP transition rate must be >= 0: "
                            + from.getKey() + " -> " + to.getKey());
                }
            }
        }
    }

    public int levelCount() {
        return levels.size();
    }

    /** Transition rate (per second) from level index {@code from} to {@code to}; 0 if not configured. */
    public double rate(int from, int to) {
        Map<String, Double> out = transitionRates.get(levels.get(from).name());
        if (out == null) {
            return 0;
        }
        return out.getOrDefault(levels.get(to).name(), 0.0);
    }

    /** Total exit rate of level {@code from} (per second). 0 = absorbing level. */
    public double exitRate(int from) {
        double sum = 0;
        for (int to = 0; to < levels.size(); to++) {
            sum += rate(from, to);
        }
        return sum;
    }

    /** The largest multiplier of all levels. */
    public double maxMultiplier() {
        return levels.stream().mapToDouble(Level::multiplier).max().orElseThrow();
    }

    private static void requireLevel(Set<String> names, String name) {
        if (!names.contains(name)) {
            throw new IllegalArgumentException("unknown MMPP level in transitionRates: " + name);
        }
    }

    private static Map<String, Map<String, Double>> copy(Map<String, Map<String, Double>> rates) {
        Map<String, Map<String, Double>> copy = new LinkedHashMap<>();
        rates.forEach((from, to) -> copy.put(from, to == null ? Map.of() : Map.copyOf(to)));
        return Map.copyOf(copy);
    }
}
