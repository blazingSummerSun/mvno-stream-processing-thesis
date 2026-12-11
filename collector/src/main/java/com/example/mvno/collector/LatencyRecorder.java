package com.example.mvno.collector;

import org.HdrHistogram.Histogram;

/**
 * Per-event latency in the sense of Karimov et al.: wall clock of the collector when it receives the rated event minus
 * the event's intended send time ({@code scheduledSendTime}). Because the generator sends open-loop and stamps the
 * intended time, waiting in the generator, the broker, the pipeline and the collector are all included (no coordinated
 * omission). Events intended before the end of the warm-up are left out of the whole-run histogram, but are part of
 * the 1-s time series.
 */
final class LatencyRecorder {

    private final long warmUpEndMicros;
    private final DurationRecorder recorder = new DurationRecorder();

    LatencyRecorder(long warmUpEndMicros) {
        this.warmUpEndMicros = warmUpEndMicros;
    }

    void record(long receiveMicros, long scheduledSendTimeMicros) {
        recorder.record(receiveMicros - scheduledSendTimeMicros, scheduledSendTimeMicros >= warmUpEndMicros);
    }

    Histogram closeInterval() {
        return recorder.closeInterval();
    }

    Histogram afterWarmUp() {
        return recorder.total();
    }

    long negative() {
        return recorder.negative();
    }

    long clipped() {
        return recorder.clipped();
    }
}
