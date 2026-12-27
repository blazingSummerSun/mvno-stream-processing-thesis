package com.example.mvno.collector;

/**
 * When the collector stops. Normal end: flush events from every input partition have arrived in {@code rated-events}
 * and both readers have drained the output after a common quiet period. The hard deadline applies during drain.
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

    boolean readyToCheckDrain(long nowNanos, long flushSeen) {
        return flushSeen >= flushExpected && nowNanos - lastRecordNanos >= quietNanos;
    }

    State state(long nowNanos, long flushSeen, boolean drained) {
        if (nowNanos - deadlineNanos >= 0) {
            return State.TIMEOUT;
        }
        if (drained && readyToCheckDrain(nowNanos, flushSeen)) {
            return State.DONE;
        }
        if (nowNanos - lastRecordNanos >= idleNanos) {
            return State.IDLE_TIMEOUT;
        }
        return State.RUNNING;
    }
}
