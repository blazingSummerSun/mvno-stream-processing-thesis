package com.example.mvno.benchmarks;

import org.openjdk.jmh.annotations.Benchmark;

/** Placeholder until Phase 1 adds benchmarks of the common processing steps. */
public class NoopBenchmark {

    @Benchmark
    public long baseline() {
        return System.nanoTime();
    }
}
