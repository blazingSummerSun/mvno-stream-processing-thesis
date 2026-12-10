package com.example.mvno.common.validation;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.mvno.common.TestEvents;
import com.example.mvno.common.model.EventType;
import com.example.mvno.common.model.RejectReason;
import com.example.mvno.common.model.TrafficEvent;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class EventValidatorTest {

    private final EventValidator validator = new EventValidator();

    static Stream<TrafficEvent> validEvents() {
        TrafficEvent base = TestEvents.voice(1);
        return Stream.of(
                TestEvents.voice(1),
                TestEvents.voice(EventValidator.MAX_VOICE_DURATION_SEC),
                TestEvents.sms(1),
                TestEvents.sms(EventValidator.MAX_SMS_COUNT),
                TestEvents.data(1),
                TestEvents.data(EventValidator.MAX_DATA_BYTES),
                base.withPadding("x".repeat(EventValidator.MAX_PADDING_LENGTH)),
                with(base, b -> b.msisdn = "12345678"),
                with(base, b -> b.msisdn = "123456789012345"),
                with(base, b -> b.scheduledSendTime = b.eventTime));
    }

    @ParameterizedTest
    @MethodSource("validEvents")
    void acceptsValidEvents(TrafficEvent event) {
        assertThat(validator.validate(event)).isEqualTo(new ValidationResult.Valid(event));
    }

    static Stream<Arguments> invalidEvents() {
        TrafficEvent voice = TestEvents.voice(60);
        return Stream.of(
                Arguments.of(with(voice, b -> b.type = null), RejectReason.MISSING_FIELD),
                Arguments.of(with(voice, b -> b.msisdn = null), RejectReason.MISSING_FIELD),
                Arguments.of(with(voice, b -> b.msisdn = " "), RejectReason.MISSING_FIELD),
                Arguments.of(with(voice, b -> b.imsi = null), RejectReason.MISSING_FIELD),
                Arguments.of(with(voice, b -> b.cellId = ""), RejectReason.MISSING_FIELD),
                Arguments.of(with(voice, b -> b.padding = null), RejectReason.MISSING_FIELD),
                Arguments.of(with(voice, b -> b.eventId = 0), RejectReason.OUT_OF_RANGE),
                Arguments.of(with(voice, b -> b.msisdn = "1234567"), RejectReason.OUT_OF_RANGE),
                Arguments.of(with(voice, b -> b.msisdn = "1234567890123456"), RejectReason.OUT_OF_RANGE),
                Arguments.of(with(voice, b -> b.msisdn = "99900000004a"), RejectReason.OUT_OF_RANGE),
                Arguments.of(with(voice, b -> b.imsi = "00101000000004"), RejectReason.OUT_OF_RANGE),
                Arguments.of(with(voice, b -> b.eventTime = 0), RejectReason.OUT_OF_RANGE),
                Arguments.of(with(voice, b -> b.scheduledSendTime = b.eventTime - 1), RejectReason.OUT_OF_RANGE),
                Arguments.of(voice.withPadding("x".repeat(EventValidator.MAX_PADDING_LENGTH + 1)),
                        RejectReason.OUT_OF_RANGE),
                Arguments.of(TestEvents.voice(0), RejectReason.OUT_OF_RANGE),
                Arguments.of(TestEvents.voice(EventValidator.MAX_VOICE_DURATION_SEC + 1), RejectReason.OUT_OF_RANGE),
                Arguments.of(TestEvents.sms(0), RejectReason.OUT_OF_RANGE),
                Arguments.of(TestEvents.sms(EventValidator.MAX_SMS_COUNT + 1), RejectReason.OUT_OF_RANGE),
                Arguments.of(TestEvents.data(0), RejectReason.OUT_OF_RANGE),
                Arguments.of(TestEvents.data(-5), RejectReason.OUT_OF_RANGE),
                Arguments.of(TestEvents.data(EventValidator.MAX_DATA_BYTES + 1), RejectReason.OUT_OF_RANGE),
                Arguments.of(with(voice, b -> b.bytes = 1), RejectReason.INCONSISTENT_USAGE),
                Arguments.of(with(TestEvents.sms(1), b -> b.durationSec = 1), RejectReason.INCONSISTENT_USAGE),
                Arguments.of(with(TestEvents.data(1), b -> b.smsCount = 1), RejectReason.INCONSISTENT_USAGE));
    }

    @ParameterizedTest
    @MethodSource("invalidEvents")
    void rejectsInvalidEventsWithReason(TrafficEvent event, RejectReason expected) {
        assertThat(validator.validate(event))
                .isInstanceOfSatisfying(ValidationResult.Invalid.class, invalid -> {
                    assertThat(invalid.reason()).isEqualTo(expected);
                    assertThat(invalid.detail()).isNotBlank();
                });
    }

    /** Mutable copy of an event for concise test variations. */
    private static final class Builder {
        long eventId;
        EventType type;
        String msisdn;
        String imsi;
        String cellId;
        long eventTime;
        long scheduledSendTime;
        int durationSec;
        long bytes;
        int smsCount;
        String padding;
    }

    private static TrafficEvent with(TrafficEvent e, java.util.function.Consumer<Builder> change) {
        Builder b = new Builder();
        b.eventId = e.eventId();
        b.type = e.type();
        b.msisdn = e.msisdn();
        b.imsi = e.imsi();
        b.cellId = e.cellId();
        b.eventTime = e.eventTime();
        b.scheduledSendTime = e.scheduledSendTime();
        b.durationSec = e.durationSec();
        b.bytes = e.bytes();
        b.smsCount = e.smsCount();
        b.padding = e.padding();
        change.accept(b);
        return new TrafficEvent(b.eventId, b.type, b.msisdn, b.imsi, b.cellId, b.eventTime, b.scheduledSendTime,
                b.durationSec, b.bytes, b.smsCount, b.padding);
    }
}
