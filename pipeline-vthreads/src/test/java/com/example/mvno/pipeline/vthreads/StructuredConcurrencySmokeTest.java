package com.example.mvno.pipeline.vthreads;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.concurrent.StructuredTaskScope;
import java.util.concurrent.StructuredTaskScope.Joiner;
import java.util.concurrent.StructuredTaskScope.Subtask;
import org.junit.jupiter.api.Test;

/** Verifies that the JDK 25 preview API (JEP 505) compiles and runs in this module. */
class StructuredConcurrencySmokeTest {

    @Test
    void forksRunOnVirtualThreadsAndJoin() throws InterruptedException {
        try (var scope = StructuredTaskScope.open(Joiner.<Boolean>allSuccessfulOrThrow())) {
            Subtask<Boolean> first = scope.fork(() -> Thread.currentThread().isVirtual());
            Subtask<Boolean> second = scope.fork(() -> Thread.currentThread().isVirtual());
            scope.join();

            assertThat(first.get()).isTrue();
            assertThat(second.get()).isTrue();
        }
    }
}
