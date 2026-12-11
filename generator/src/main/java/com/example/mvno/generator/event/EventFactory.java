package com.example.mvno.generator.event;

import com.example.mvno.common.codec.EventCodec;
import com.example.mvno.common.model.EventType;
import com.example.mvno.common.model.RejectReason;
import com.example.mvno.common.model.TrafficEvent;
import com.example.mvno.common.reference.ReferenceData;
import com.example.mvno.common.reference.ReferenceDataConfig;
import com.example.mvno.common.validation.EventValidator;
import com.example.mvno.generator.scenario.Scenario;
import java.util.Arrays;
import java.util.SplittableRandom;

/**
 * Builds the serialized input events of a run: event type from the mix, subscriber with Zipf popularity, usage,
 * event time, message size (via {@link EventCodec#padToSize}), and a configurable share of deliberately invalid
 * events covering every {@link RejectReason}.
 *
 * <p>Every random choice has its own stream split from one seed, in a fixed order, so the same scenario gives a
 * byte-identical sequence (apart from the absolute times) and one feature does not shift the others.
 * Not thread-safe; used by the single event-building thread.
 */
public final class EventFactory {

    /**
     * One built event.
     *
     * @param msisdn         Kafka key
     * @param intendedReject the defect built into it on purpose, or null for a valid event
     */
    public record GeneratedEvent(long eventId, String msisdn, long eventTimeMicros, byte[] payload,
                                 RejectReason intendedReject) {
    }

    private static final EventType[] TYPES = EventType.values();
    private static final RejectReason[] REASONS = RejectReason.values();

    private final Scenario scenario;
    private final EventCodec codec;
    private final ZipfSampler zipf;
    private final double[] typeCdf;
    private final double[] reasonCdf;
    private final SizeDistribution[] sizes = new SizeDistribution[TYPES.length];
    private final long delayMinMicros;
    private final long delayMaxMicros;

    private final SplittableRandom typeRandom;
    private final SplittableRandom subscriberRandom;
    private final SplittableRandom cellRandom;
    private final SplittableRandom usageRandom;
    private final SplittableRandom delayRandom;
    private final SplittableRandom sizeRandom;
    private final SplittableRandom invalidRandom;

    public EventFactory(Scenario scenario, EventCodec codec, SplittableRandom random) {
        this.scenario = scenario;
        this.codec = codec;
        this.zipf = new ZipfSampler(scenario.subscribers().count(), scenario.subscribers().zipfExponent());
        this.typeCdf = cdf(Arrays.stream(TYPES).mapToDouble(t -> scenario.eventMix().get(t)).toArray());
        this.reasonCdf = cdf(Arrays.stream(REASONS)
                .mapToDouble(r -> scenario.invalid().weights().getOrDefault(r, 0.0)).toArray());
        for (EventType type : TYPES) {
            sizes[type.ordinal()] = scenario.messageSize().get(type);
        }
        this.delayMinMicros = scenario.eventTimeDelay().min().toNanos() / 1_000;
        this.delayMaxMicros = scenario.eventTimeDelay().max().toNanos() / 1_000;
        // Fixed split order: changing it changes every generated run.
        this.typeRandom = random.split();
        this.subscriberRandom = random.split();
        this.cellRandom = random.split();
        this.usageRandom = random.split();
        this.delayRandom = random.split();
        this.sizeRandom = random.split();
        this.invalidRandom = random.split();
    }

    public GeneratedEvent create(long eventId, long scheduledSendTimeMicros) {
        EventType type = TYPES[pick(typeCdf, typeRandom.nextDouble())];
        int subscriber = zipf.sample(subscriberRandom);
        String msisdn = ReferenceData.msisdnOf(subscriber);
        String cellId = "CELL-" + cellRandom.nextInt(scenario.usage().cellCount());
        long delay = delayMaxMicros == delayMinMicros
                ? delayMinMicros : delayRandom.nextLong(delayMinMicros, delayMaxMicros + 1);
        long eventTime = scheduledSendTimeMicros - delay;
        int durationSec = type == EventType.VOICE ? voiceDuration() : 0;
        int smsCount = type == EventType.SMS ? 1 + usageRandom.nextInt(scenario.usage().smsCountMax()) : 0;
        long bytes = type == EventType.DATA ? dataBytes() : 0;
        int size = sizes[type.ordinal()].sample(sizeRandom);

        TrafficEvent event = new TrafficEvent(eventId, type, msisdn, ReferenceData.imsiOf(subscriber), cellId,
                eventTime, scheduledSendTimeMicros, durationSec, bytes, smsCount, "");

        RejectReason defect = null;
        if (scenario.invalid().share() > 0 && invalidRandom.nextDouble() < scenario.invalid().share()) {
            defect = REASONS[pick(reasonCdf, invalidRandom.nextDouble())];
        }
        byte[] payload;
        if (defect == RejectReason.MALFORMED_PAYLOAD) {
            byte[] valid = codec.encode(codec.padToSize(event, size));
            payload = Arrays.copyOf(valid, valid.length / 2); // truncated JSON
        } else {
            if (defect != null) {
                event = withDefect(event, defect, subscriber);
            }
            payload = codec.encode(codec.padToSize(event, size));
        }
        return new GeneratedEvent(eventId, event.msisdn(), eventTime, payload, defect);
    }

    /** Applies exactly one defect that the validator / enrichment rejects with {@code reason}. */
    private TrafficEvent withDefect(TrafficEvent e, RejectReason reason, int subscriber) {
        return switch (reason) {
            case MISSING_FIELD -> new TrafficEvent(e.eventId(), e.type(), e.msisdn(), e.imsi(), "",
                    e.eventTime(), e.scheduledSendTime(), e.durationSec(), e.bytes(), e.smsCount(), "");
            case OUT_OF_RANGE -> switch (e.type()) {
                case VOICE -> usage(e, EventValidator.MAX_VOICE_DURATION_SEC + 1, 0, 0);
                case SMS -> usage(e, 0, 0, EventValidator.MAX_SMS_COUNT + 1);
                case DATA -> usage(e, 0, EventValidator.MAX_DATA_BYTES + 1, 0);
            };
            case INCONSISTENT_USAGE -> switch (e.type()) {
                case VOICE -> usage(e, e.durationSec(), 1, 0);
                case SMS -> usage(e, 1, 0, e.smsCount());
                case DATA -> usage(e, 0, e.bytes(), 1);
            };
            case UNKNOWN_SUBSCRIBER -> {
                int unknown = (int) Math.min(ReferenceDataConfig.MAX_SUBSCRIBERS,
                        (long) scenario.subscribers().count() + subscriber);
                yield new TrafficEvent(e.eventId(), e.type(), ReferenceData.msisdnOf(unknown), e.imsi(),
                        e.cellId(), e.eventTime(), e.scheduledSendTime(), e.durationSec(), e.bytes(),
                        e.smsCount(), "");
            }
            case MALFORMED_PAYLOAD -> throw new IllegalArgumentException("malformed payloads are built from bytes");
        };
    }

    private static TrafficEvent usage(TrafficEvent e, int durationSec, long bytes, int smsCount) {
        return new TrafficEvent(e.eventId(), e.type(), e.msisdn(), e.imsi(), e.cellId(), e.eventTime(),
                e.scheduledSendTime(), durationSec, bytes, smsCount, "");
    }

    private int voiceDuration() {
        double mean = scenario.usage().voiceDurationSecMean();
        double value = -Math.log(1.0 - usageRandom.nextDouble()) * mean;
        return Math.clamp((long) Math.ceil(value), 1, EventValidator.MAX_VOICE_DURATION_SEC);
    }

    private long dataBytes() {
        double value = scenario.usage().dataBytesMedian()
                * Math.exp(scenario.usage().dataBytesSigma() * usageRandom.nextGaussian());
        return Math.clamp(Math.round(value), 1, EventValidator.MAX_DATA_BYTES);
    }

    /** Normalized cumulative weights; the last entry is exactly 1. */
    private static double[] cdf(double[] weights) {
        double total = Arrays.stream(weights).sum();
        double[] cdf = new double[weights.length];
        double sum = 0;
        for (int i = 0; i < weights.length; i++) {
            sum += total > 0 ? weights[i] / total : 0;
            cdf[i] = sum;
        }
        // Close the rounding gap at the last entry with a positive weight, so zero weights are never picked.
        int last = weights.length - 1;
        while (last > 0 && weights[last] == 0) {
            last--;
        }
        Arrays.fill(cdf, last, cdf.length, 1.0);
        return cdf;
    }

    /** First index with {@code u < cdf[i]}; entries with zero weight are never returned. */
    private static int pick(double[] cdf, double u) {
        for (int i = 0; i < cdf.length; i++) {
            if (u < cdf[i]) {
                return i;
            }
        }
        return cdf.length - 1;
    }
}
