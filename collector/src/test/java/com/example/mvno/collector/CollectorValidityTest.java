package com.example.mvno.collector;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class CollectorValidityTest {

    private static CollectorValidity validity() {
        return new CollectorValidity(CollectorConfig.ValidityConfig.DEFAULT); // 50 ms, 100/s, 100 records, p99.9 100 ms
    }

    @Test
    void smallBacklogAtHighRateIsValid() {
        CollectorValidity v = validity();
        for (long s = 0; s < 10; s++) {
            CollectorValidity.Sample sample = v.sample(s, 100_000, 2_000, true); // 20 ms of input
            assertThat(sample.violation()).isFalse();
            assertThat(sample.behindSeconds()).isEqualTo(0.02);
        }
        v.recordBatch(5_000, true);
        assertThat(v.result().valid()).isTrue();
        assertThat(v.result().maxRecordsBehind()).isEqualTo(2_000);
    }

    @Test
    void backlogLongerThanTheLimitIsInvalid() {
        CollectorValidity v = validity();
        v.sample(1, 100_000, 1_000, true);
        CollectorValidity.Sample sample = v.sample(2, 100_000, 10_000, true); // 100 ms of input
        assertThat(sample.violation()).isTrue();
        CollectorValidity.Result r = v.result();
        assertThat(r.valid()).isFalse();
        assertThat(r.violatingSeconds()).isEqualTo(1);
        assertThat(r.firstViolationEpochSecond()).isEqualTo(2);
        assertThat(r.reasons().getFirst()).contains("collector fell behind");
    }

    @Test
    void rateIsTheMeanOfTheLastFiveSeconds() {
        CollectorValidity v = validity();
        for (long s = 0; s < 5; s++) {
            v.sample(s, 1_000, 0, true);
        }
        CollectorValidity.Sample sample = v.sample(5, 11_000, 60, true); // window 4 x 1000 + 11000 -> 3000/s
        assertThat(sample.ratePerSecond()).isEqualTo(3_000);
        assertThat(sample.behindSeconds()).isEqualTo(0.02);
    }

    @Test
    void zeroRateUsesTheAbsoluteLimitInsteadOfDividing() {
        CollectorValidity v = validity();
        CollectorValidity.Sample idle = v.sample(1, 0, 0, true);
        assertThat(idle.behindSeconds()).isNull();
        assertThat(idle.violation()).isFalse();
        CollectorValidity.Sample stuck = v.sample(2, 0, 101, true);
        assertThat(stuck.violation()).isTrue();
        assertThat(v.result().valid()).isFalse();
    }

    @Test
    void lowRateWithSmallAndLargeBacklog() {
        CollectorValidity small = validity();
        assertThat(small.sample(1, 50, 80, true).violation()).isFalse(); // 50/s < 100/s: 80 <= 100 records
        assertThat(small.result().valid()).isTrue();
        CollectorValidity large = validity();
        assertThat(large.sample(1, 50, 500, true).violation()).isTrue();
        assertThat(large.result().valid()).isFalse();
    }

    @Test
    void transactionalOutputWithCommitDelayIsNotInvalid() {
        // Kafka Streams exactly-once: records become visible ~150 ms after they were appended (transaction commit).
        // The append age is large, but the collector reads each committed batch at once: little behind, short batches.
        CollectorValidity v = validity();
        DurationRecorder appendAge = new DurationRecorder();
        for (long s = 0; s < 30; s++) {
            for (int i = 0; i < 100; i++) {
                appendAge.record(150_000, true);
            }
            assertThat(v.sample(s, 50_000, 1_500, true).violation()).isFalse(); // 30 ms of input
            v.recordBatch(3_000, true);
        }
        assertThat(appendAge.total().getValueAtPercentile(99)).isGreaterThan(100_000);
        assertThat(v.result().valid()).isTrue();
    }

    @Test
    void slowBatchesAreInvalid() {
        CollectorValidity v = validity();
        for (int i = 0; i < 1000; i++) {
            v.recordBatch(i < 995 ? 2_000 : 250_000, true); // 0.5 % of batches take 250 ms
        }
        CollectorValidity.Result r = v.result();
        assertThat(r.valid()).isFalse();
        assertThat(r.batchTimeAtPercentileMicros()).isGreaterThan(100_000);
    }

    @Test
    void warmUpIsIgnored() {
        CollectorValidity v = validity();
        assertThat(v.sample(1, 0, 1_000_000, false).violation()).isFalse();
        v.recordBatch(10_000_000, false);
        assertThat(v.result().valid()).isTrue();
        assertThat(v.result().samples()).isZero();
    }
}
