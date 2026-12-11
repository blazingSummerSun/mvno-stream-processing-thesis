package com.example.mvno.generator.expected;

import com.example.mvno.common.model.EventType;
import com.example.mvno.common.model.RejectReason;
import com.example.mvno.generator.metrics.LagSummary;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import tools.jackson.databind.SerializationFeature;
import tools.jackson.databind.json.JsonMapper;

/**
 * Content of {@code expected.json}, written at the end of a run. The collector compares the pipeline output
 * against it. All times are epoch microseconds, all lags microseconds, money in micro-units.
 *
 * @param startEpochMicros t0: intended send time offset 0 (scheduledSendTime = t0 + offset)
 * @param warmUpEndMicros  events with scheduledSendTime before this belong to the warm-up
 * @param eventsPlanned    traffic events built (without flush events)
 * @param eventsSent       events handed to the producer (traffic + flush)
 * @param eventsAcked      events acknowledged by the broker (traffic + flush)
 * @param validEvents      traffic events that the pipelines must write to {@code rated-events}
 * @param rejected         traffic events per reject reason ({@code dead-letter})
 * @param valid            false if the generator itself did not keep its schedule or lost events
 */
public record ExpectedReport(
        String scenario,
        long seed,
        double rateScale,
        String topic,
        int partitions,
        long startEpochMicros,
        long endEpochMicros,
        long warmUpEndMicros,
        long firstEventId,
        long lastEventId,
        long eventsPlanned,
        long eventsSent,
        long eventsAcked,
        long producerErrors,
        long validEvents,
        Map<RejectReason, Long> rejected,
        Map<EventType, ExpectedTotals.TypeTotals> perType,
        long totalCostMicros,
        PartitionLoad partitionLoad,
        Flush flush,
        LagSummary sendLagAfterWarmUp,
        LagSummary sendLagWholeRun,
        Map<String, Object> producerConfig,
        boolean valid,
        List<String> invalidReasons) {

    /** Share of traffic events per partition and the ratio of the largest share to the mean share. */
    public record PartitionLoad(List<Double> shares, double maxToMean) {

        public static PartitionLoad of(long[] eventsPerPartition) {
            long total = 0;
            long max = 0;
            for (long n : eventsPerPartition) {
                total += n;
                max = Math.max(max, n);
            }
            if (total == 0) {
                return new PartitionLoad(List.of(), 0);
            }
            long sum = total;
            List<Double> shares = java.util.Arrays.stream(eventsPerPartition)
                    .mapToObj(n -> (double) n / sum).toList();
            double mean = (double) total / eventsPerPartition.length;
            return new PartitionLoad(shares, max / mean);
        }
    }

    /** Flush events: one per partition, recognised by msisdn (see {@code ControlEvents}). */
    public record Flush(String msisdn, long firstEventId, long count, long eventTimeMicros) {
    }

    private static final JsonMapper MAPPER = JsonMapper.builder().enable(SerializationFeature.INDENT_OUTPUT).build();

    public void write(Path file) {
        try {
            Files.createDirectories(file.toAbsolutePath().getParent());
            Files.writeString(file, toJson());
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot write " + file, e);
        }
    }

    public String toJson() {
        return MAPPER.writeValueAsString(this);
    }

    public static ExpectedReport read(Path file) {
        try {
            return MAPPER.readValue(Files.readString(file), ExpectedReport.class);
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot read " + file, e);
        }
    }
}
