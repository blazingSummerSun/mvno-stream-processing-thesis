package com.example.mvno.generator.schedule;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.mvno.generator.metrics.GeneratorMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import org.junit.jupiter.api.Test;

class OpenLoopSchedulerTest {

    private static final long SPIN_THRESHOLD = 100_000;

    @Test
    void sendsEveryEventAtOrAfterItsIntendedTimeWithSmallLag() throws InterruptedException {
        int n = 20_000;
        long gap = 50_000; // 20k events/s for 1 s
        GeneratorMetrics metrics = metrics();
        RecordingSink sink = new RecordingSink(metrics);
        BlockingQueue<Chunk> queue = queueOf(n, gap);
        long t0 = System.nanoTime() + 50_000_000;

        new OpenLoopScheduler(sink, metrics, SPIN_THRESHOLD).run(queue, t0);

        assertThat(sink.sent).hasSize(n);
        for (RecordingSink.Sent s : sink.sent) {
            assertThat(s.nanoTime()).isGreaterThanOrEqualTo(t0 + s.event().offsetNanos());
        }
        // generous bounds for a shared machine; the measured values are reported in DESIGN.md
        assertThat(metrics.summary(false).p99Micros()).isLessThan(2_000);
        assertThat(metrics.summary(false).count()).isEqualTo(n);
    }

    @Test
    void stalledSinkDelaysSendsButNotTheScheduleThenCatchesUp() throws InterruptedException {
        int n = 10_000;
        long gap = 100_000; // 10k events/s for 1 s
        GeneratorMetrics metrics = metrics();
        RecordingSink sink = new RecordingSink(metrics) {
            @Override
            public void send(PlannedEvent event) {
                super.send(event);
                if (sent.size() == 2_000) {
                    sleep(200); // e.g. a blocked producer or a GC pause
                }
            }
        };
        long t0 = System.nanoTime() + 50_000_000;

        new OpenLoopScheduler(sink, metrics, SPIN_THRESHOLD).run(queueOf(n, gap), t0);

        assertThat(sink.sent).hasSize(n);
        // intended times are unchanged (open loop): event i is still intended at i * gap
        for (int i = 0; i < n; i++) {
            assertThat(sink.sent.get(i).event().offsetNanos()).isEqualTo(i * gap);
        }
        long lagAfterStall = sink.sent.get(2_000).nanoTime() - (t0 + 2_000 * gap);
        assertThat(lagAfterStall).isGreaterThan(190_000_000L);
        // the backlog is sent in a burst (much faster than the schedule), then the sender is on time again
        long burst = sink.sent.get(3_000).nanoTime() - sink.sent.get(2_000).nanoTime();
        assertThat(burst).isLessThan(50_000_000L);
        long lagAtEnd = sink.sent.get(n - 1).nanoTime() - (t0 + (n - 1) * gap);
        assertThat(lagAtEnd).isLessThan(2_000_000L);
        assertThat(metrics.summary(false).maxMicros()).isGreaterThan(190_000);
    }

    private static GeneratorMetrics metrics() {
        return new GeneratorMetrics(new SimpleMeterRegistry(), Duration.ZERO);
    }

    private static BlockingQueue<Chunk> queueOf(int n, long gapNanos) {
        BlockingQueue<Chunk> queue = new ArrayBlockingQueue<>(n / 100 + 2);
        for (int c = 0; c < n / 100; c++) {
            PlannedEvent[] events = new PlannedEvent[100];
            for (int i = 0; i < 100; i++) {
                long offset = (c * 100L + i) * gapNanos;
                events[i] = new PlannedEvent(offset, 0, new byte[0], new byte[0], 0, false);
            }
            queue.add(new Chunk(events, 100));
        }
        queue.add(Chunk.END);
        return queue;
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
