package com.example.mvno.collector;

/**
 * When the collector stops. Normal end: flush events from every input partition have arrived in {@code rated-events}
 * (so every pipeline task has processed all input and closed all windows) and nothing arrived for the quiet period
 * (aggregates closed by the flush, stragglers). Otherwise a timeout ends the run, which is then incomplete.
 * Times are {@code System.nanoTime()} values.
 */
final class EndOfRun {

    enum State { RUNNING, DONE, TIMEOUT, IDLE_TIMEOUT }

    private final long flushExpected;
    private final long quietNanos;
    private final long deadlineNanos;
    private final long idleNanos;
    private long lastRecordNanos;

    EndOfRun(long flushExpected, long startNanos, long quietNanos, long timeoutNanos, long idleNanos) {
        this.flushExpected = flushExpected;
        this.quietNanos = quietNanos;
        this.deadlineNanos = startNanos + timeoutNanos;
        this.idleNanos = idleNanos;
        this.lastRecordNanos = startNanos;
    }

    void onRecords(long nowNanos) {
        lastRecordNanos = nowNanos;
    }

    State state(long nowNanos, long flushSeen) {
        long quiet = nowNanos - lastRecordNanos;
        if (flushSeen >= flushExpected && quiet >= quietNanos) {
            return State.DONE;
        }
        if (nowNanos - deadlineNanos >= 0) {
            return State.TIMEOUT;
        }
        if (quiet >= idleNanos) {
            return State.IDLE_TIMEOUT;
        }
        return State.RUNNING;
    }
}
