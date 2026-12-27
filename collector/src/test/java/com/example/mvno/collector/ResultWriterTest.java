package com.example.mvno.collector;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.HdrHistogram.Histogram;
import org.HdrHistogram.HistogramLogReader;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ResultWriterTest {

    @TempDir
    Path dir;

    @Test
    void hlogCanBeReadBackAndCsvHasHeaderAndRows() throws Exception {
        long t0Ms = 1_765_000_000_000L;
        try (ResultWriter writer = new ResultWriter(dir, t0Ms)) {
            for (int s = 0; s < 3; s++) {
                Histogram h = new Histogram(DurationRecorder.MAX_MICROS, 3);
                h.recordValue(1_000L * (s + 1));
                writer.interval(t0Ms / 1000 + s, h);
            }
            writer.timeseries(List.of(
                    new IntervalRow(1, 0, "normal", true, 10, 0, 1, 0, 1000, 2000, 3000, 4000, 5000, 7L, null, 300,
                            100, 200, false, new IntervalRow.LagSample(2_000_100L, 3L),
                            new IntervalRow.LagSample(2_000_250L, 4L)),
                    new IntervalRow(2, 1, "burst", false, 30, 1, 0, 2, 1000, 2000, 3000, 4000, 5000, 7L, 12.5, 300,
                            100, 200, true, new IntervalRow.LagSample(3_000_100L, 3L),
                            new IntervalRow.LagSample(3_000_250L, 4L))));
        }
        HistogramLogReader reader = new HistogramLogReader(dir.resolve(ResultWriter.LATENCY_LOG).toFile());
        int intervals = 0;
        Histogram h;
        while ((h = (Histogram) reader.nextIntervalHistogram()) != null) {
            assertThat(h.getTotalCount()).isEqualTo(1);
            assertThat(h.getStartTimeStamp()).isEqualTo(t0Ms + intervals * 1000L);
            intervals++;
        }
        assertThat(intervals).isEqualTo(3);

        List<String> csv = Files.readAllLines(dir.resolve(ResultWriter.TIMESERIES));
        assertThat(csv).hasSize(3);
        assertThat(csv.getFirst()).isEqualTo(IntervalRow.CSV_HEADER);
        assertThat(csv.get(1).split(",", -1)).hasSize(IntervalRow.CSV_HEADER.split(",").length);
        assertThat(csv.get(1)).startsWith("1,0,normal,1,10,0,1,0,1.000,2.000,3.000,4.000,5.000,7,,0.300");
        assertThat(csv.get(2)).contains(",12.500,").endsWith(",1,KNOWN,KNOWN,3000100,3000250,150,3,4");
    }
}
