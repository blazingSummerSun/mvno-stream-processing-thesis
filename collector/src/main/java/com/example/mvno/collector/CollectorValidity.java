package com.example.mvno.collector;

import com.example.mvno.common.run.LagSummary;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import org.HdrHistogram.Histogram;

/**
 * The collector's own validity rule. The collector is a measuring instrument: if it falls behind, part of the measured
 * latency is its own. Two signals, both only after warm-up:
 * <ul>
 *   <li><b>Behind time</b>, sampled every second: records not yet read (consumer lag to the log end, or to the last
 *   stable offset with read_committed) divided by the current input rate (records/s received over the last 5 s). Below
 *   {@code minRateForTime} the rate is too small to divide by, and the absolute limit
 *   {@code maxRecordsBehindLowRate} applies instead.</li>
 *   <li><b>Batch processing time</b>: from the return of {@code poll()} to the end of processing its records; the
 *   configured percentile must stay below {@code maxBatchTime}.</li>
 * </ul>
 * Deliberately <i>not</i> used: the age of a record when it is read (receive time - broker append time). For a
 * transactional producer (Kafka Streams exactly-once) it includes the wait until the transaction commits, which
 * belongs to the pipeline. It is reported for information only.
 */
final class CollectorValidity {

    static final int RATE_WINDOW_SECONDS = 5;

    private final CollectorConfig.ValidityConfig config;
    private final Deque<Long> recentCounts = new ArrayDeque<>();
    private final Histogram batchTimes = new Histogram(DurationRecorder.MAX_MICROS, 3);
    private long samples;
    private long violations;
    private long unavailableSeconds;
    private long maxRecordsBehind;
    private double maxBehindSeconds;
    private Long firstViolationEpochSecond;

    CollectorValidity(CollectorConfig.ValidityConfig config) {
        this.config = config;
    }

    void recordBatch(long micros, boolean afterWarmUp) {
        if (afterWarmUp) {
            batchTimes.recordValue(Math.min(Math.max(micros, 0), DurationRecorder.MAX_MICROS));
        }
    }

    /** One second's sample. */
    record Sample(long recordsBehind, double ratePerSecond, Double behindSeconds, boolean violation) {
    }

    /**
     * Called once per second.
     *
     * @param receivedInSecond records (all topics) received in this second
     * @param recordsBehind    records behind on all assigned partitions, summed
     */
    Sample sample(long epochSecond, long receivedInSecond, long recordsBehind, boolean afterWarmUp) {
        addReceived(receivedInSecond);
        if (recentCounts.contains(-1L)) {
            if (afterWarmUp) {
                unavailableSeconds++;
            }
            return new Sample(recordsBehind, Double.NaN, null, false);
        }
        double rate = recentCounts.stream().mapToLong(Long::longValue).sum() / (double) recentCounts.size();
        Double behindSeconds = rate >= config.minRateForTime() ? recordsBehind / rate : null;
        boolean violation = behindSeconds != null
                ? behindSeconds > config.maxBehindTime().toNanos() / 1e9
                : recordsBehind > config.maxRecordsBehindLowRate();
        if (afterWarmUp) {
            samples++;
            maxRecordsBehind = Math.max(maxRecordsBehind, recordsBehind);
            if (behindSeconds != null) {
                maxBehindSeconds = Math.max(maxBehindSeconds, behindSeconds);
            }
            if (violation) {
                violations++;
                if (firstViolationEpochSecond == null) {
                    firstViolationEpochSecond = epochSecond;
                }
            }
        }
        return new Sample(recordsBehind, rate, behindSeconds, violation && afterWarmUp);
    }

    /** A negative received count means an entire reader's count is unavailable. */
    void sampleUnavailable(long received, boolean afterWarmUp) {
        addReceived(received);
        if (afterWarmUp) {
            unavailableSeconds++;
        }
    }

    private void addReceived(long received) {
        recentCounts.addLast(received);
        if (recentCounts.size() > RATE_WINDOW_SECONDS) {
            recentCounts.removeFirst();
        }
    }

    void mergeBatchTimes(CollectorValidity reader) {
        batchTimes.add(reader.batchTimes);
    }

    record Result(boolean valid, List<String> reasons, long samples, long violatingSeconds,
                  long unavailableSeconds, Long firstViolationEpochSecond, long maxRecordsBehind, double maxBehindMillis,
                  LagSummary batchTime, long batchTimeAtPercentileMicros) {
    }

    Result result() {
        List<String> reasons = new ArrayList<>();
        if (unavailableSeconds > 0) {
            reasons.add("collector backlog check unavailable in " + unavailableSeconds + " s");
        }
        if (violations > 0) {
            reasons.add("collector fell behind in " + violations + " s (records behind > "
                    + config.maxBehindTime().toMillis() + " ms of input, or > " + config.maxRecordsBehindLowRate()
                    + " records below " + config.minRateForTime() + " records/s)");
        }
        long atPercentile = batchTimes.getTotalCount() == 0 ? 0
                : batchTimes.getValueAtPercentile(config.batchTimePercentile());
        long maxBatchMicros = config.maxBatchTime().toNanos() / 1_000;
        if (atPercentile > maxBatchMicros) {
            reasons.add("collector fell behind: batch processing time p" + config.batchTimePercentile() + " = "
                    + atPercentile + " us > " + maxBatchMicros + " us");
        }
        return new Result(reasons.isEmpty(), List.copyOf(reasons), samples, violations, unavailableSeconds,
                firstViolationEpochSecond,
                maxRecordsBehind, maxBehindSeconds * 1_000, LagSummary.of(batchTimes), atPercentile);
    }
}
