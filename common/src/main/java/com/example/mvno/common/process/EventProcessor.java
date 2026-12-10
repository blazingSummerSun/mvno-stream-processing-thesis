package com.example.mvno.common.process;

import com.example.mvno.common.codec.CodecException;
import com.example.mvno.common.codec.EventCodec;
import com.example.mvno.common.model.DeadLetter;
import com.example.mvno.common.model.RejectReason;
import com.example.mvno.common.model.TrafficEvent;
import com.example.mvno.common.rating.Rater;
import com.example.mvno.common.reference.ReferenceData;
import com.example.mvno.common.reference.Subscriber;
import com.example.mvno.common.validation.EventValidator;
import com.example.mvno.common.validation.ValidationResult;
import java.util.Optional;

/**
 * The per-event processing chain shared by all variants: decode -> validate -> enrich -> rate.
 * Pipelines only call {@link #process(byte[])} and route the result. Stateless and thread-safe.
 */
public final class EventProcessor {

    private static final int MAX_DETAIL_LENGTH = 256;

    private final EventCodec codec;
    private final EventValidator validator;
    private final ReferenceData referenceData;
    private final Rater rater;

    public EventProcessor(EventCodec codec, EventValidator validator, ReferenceData referenceData, Rater rater) {
        this.codec = codec;
        this.validator = validator;
        this.referenceData = referenceData;
        this.rater = rater;
    }

    /** Convenience constructor with the standard validator and a rater using the reference data's peak hours. */
    public EventProcessor(EventCodec codec, ReferenceData referenceData) {
        this(codec, new EventValidator(), referenceData, new Rater(referenceData.peakHours()));
    }

    public ProcessingResult process(byte[] payload) {
        TrafficEvent event;
        try {
            event = codec.decodeTrafficEvent(payload);
        } catch (CodecException e) {
            return rejected(0, RejectReason.MALFORMED_PAYLOAD, e.getMessage(), payload);
        }
        if (validator.validate(event) instanceof ValidationResult.Invalid(RejectReason reason, String detail)) {
            return rejected(event.eventId(), reason, detail, payload);
        }
        Optional<Subscriber> subscriber = referenceData.subscriber(event.msisdn());
        if (subscriber.isEmpty()) {
            return rejected(event.eventId(), RejectReason.UNKNOWN_SUBSCRIBER,
                    "unknown msisdn " + event.msisdn(), payload);
        }
        return new ProcessingResult.Rated(
                rater.rate(event, referenceData.tariffPlan(subscriber.get().tariffPlanId())));
    }

    private static ProcessingResult rejected(long eventId, RejectReason reason, String detail, byte[] payload) {
        String shortDetail = detail == null || detail.length() <= MAX_DETAIL_LENGTH
                ? detail : detail.substring(0, MAX_DETAIL_LENGTH);
        return new ProcessingResult.Rejected(DeadLetter.of(eventId, reason, shortDetail, payload));
    }
}
