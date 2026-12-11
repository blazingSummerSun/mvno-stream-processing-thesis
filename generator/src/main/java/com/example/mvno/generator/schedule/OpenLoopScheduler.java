package com.example.mvno.generator.schedule;

import com.example.mvno.generator.metrics.GeneratorMetrics;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.locks.LockSupport;

/**
 * Open-loop sender: sends every planned event at its intended time {@code t0 + offset}, independent of how fast
 * the sink acknowledges. Runs on one platform thread.
 *
 * <ul>
 *   <li>The schedule is absolute (t0 + offset), never "previous send + gap", so it cannot drift.</li>
 *   <li>Every event that is due is sent at once; after a stall (GC pause, blocking {@code send()}, empty queue)
 *       the sender catches up in a burst. Events are never skipped or re-timed; the delay shows as send lag.</li>
 *   <li>Waiting: {@code parkNanos} for all but the last {@code spinThresholdNanos} of a gap, then a busy-spin.
 *       {@code parkNanos} overshoots by tens to hundreds of microseconds (OS timer slack), too coarse for gaps of
 *       a few microseconds at high rates; pure spinning would waste a core at low rates.</li>
 *   <li>Send lag = {@code System.nanoTime()} just before {@code send()} minus the intended time.</li>
 * </ul>
 */
public final class OpenLoopScheduler {

    private final EventSink sink;
    private final GeneratorMetrics metrics;
    private final long spinThresholdNanos;

    public OpenLoopScheduler(EventSink sink, GeneratorMetrics metrics, long spinThresholdNanos) {
        this.sink = sink;
        this.metrics = metrics;
        this.spinThresholdNanos = spinThresholdNanos;
    }

    /** Sends everything from {@code queue} until {@link Chunk#END}; {@code t0Nanos} is on the System.nanoTime() scale. */
    public void run(BlockingQueue<Chunk> queue, long t0Nanos) throws InterruptedException {
        while (true) {
            Chunk chunk = queue.poll();
            if (chunk == null) {
                metrics.queueUnderrun();
                chunk = queue.take();
            }
            if (chunk == Chunk.END) {
                return;
            }
            for (int i = 0; i < chunk.size(); i++) {
                PlannedEvent event = chunk.events()[i];
                long due = t0Nanos + event.offsetNanos();
                long now = System.nanoTime();
                if (now < due) {
                    waitUntil(due);
                    now = System.nanoTime();
                }
                sink.send(event);
                metrics.sent(event, now - due);
            }
        }
    }

    private void waitUntil(long due) {
        while (true) {
            long remaining = due - System.nanoTime();
            if (remaining <= 0) {
                return;
            }
            if (remaining > spinThresholdNanos) {
                LockSupport.parkNanos(remaining - spinThresholdNanos);
            } else {
                Thread.onSpinWait();
            }
        }
    }
}
