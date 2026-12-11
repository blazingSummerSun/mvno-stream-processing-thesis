package com.example.mvno.collector;

import com.example.mvno.common.run.RunFiles;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.PrintStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.HdrHistogram.Histogram;
import org.HdrHistogram.HistogramLogWriter;

/**
 * Result files of the collector in the run directory: {@code latency.hlog} (HdrHistogram interval log, one 1-s
 * interval histogram per line, written while the run is in progress), {@code timeseries.csv} and {@code summary.json}.
 */
final class ResultWriter implements AutoCloseable {

    static final String LATENCY_LOG = "latency.hlog";
    static final String TIMESERIES = "timeseries.csv";
    static final String SUMMARY = "summary.json";

    private final Path runDir;
    private final PrintStream hlogStream;
    private final HistogramLogWriter hlog;
    private final long baseEpochMillis;

    /** @param baseEpochMillis t0 of the run: interval times in the log are seconds relative to it */
    ResultWriter(Path runDir, long baseEpochMillis) {
        this.runDir = runDir;
        this.baseEpochMillis = baseEpochMillis;
        try {
            Files.createDirectories(runDir);
            hlogStream = new PrintStream(runDir.resolve(LATENCY_LOG).toFile(), StandardCharsets.US_ASCII);
        } catch (FileNotFoundException e) {
            throw new UncheckedIOException(e);
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot create " + runDir, e);
        }
        hlog = new HistogramLogWriter(hlogStream);
        hlog.outputComment("Latency of rated events (receive time - scheduledSendTime, run clock) in microseconds,"
                + " 1-s intervals by receive time; first deliveries only; MaxValue column in milliseconds");
        hlog.outputLogFormatVersion();
        hlog.outputStartTime(baseEpochMillis);
        hlog.setBaseTime(baseEpochMillis);
        hlog.outputBaseTime(baseEpochMillis);
        hlog.outputLegend();
    }

    /** Appends the interval histogram of the second that starts at {@code epochSecond}. */
    void interval(long epochSecond, Histogram histogram) {
        histogram.setStartTimeStamp(epochSecond * 1_000);
        histogram.setEndTimeStamp(epochSecond * 1_000 + 1_000);
        hlog.outputIntervalHistogram(histogram.getStartTimeStamp() / 1000.0 - baseEpochMillis / 1000.0,
                histogram.getEndTimeStamp() / 1000.0 - baseEpochMillis / 1000.0, histogram, 1_000.0);
    }

    void timeseries(List<IntervalRow> rows) {
        StringBuilder csv = new StringBuilder(IntervalRow.CSV_HEADER).append('\n');
        for (IntervalRow row : rows) {
            csv.append(row.toCsv()).append('\n');
        }
        RunFiles.write(runDir.resolve(TIMESERIES), csv.toString().getBytes(StandardCharsets.US_ASCII));
    }

    void summary(Summary summary) {
        RunFiles.writeJson(runDir.resolve(SUMMARY), summary);
    }

    @Override
    public void close() {
        hlogStream.close();
    }
}
