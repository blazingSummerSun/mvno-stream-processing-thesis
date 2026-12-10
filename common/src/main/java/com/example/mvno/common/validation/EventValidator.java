package com.example.mvno.common.validation;

import com.example.mvno.common.model.EventType;
import com.example.mvno.common.model.RejectReason;
import com.example.mvno.common.model.TrafficEvent;

/**
 * Checks required fields, value ranges and type/usage consistency of a decoded event.
 * Deterministic: depends only on the event, never on the system clock. Stateless and thread-safe.
 */
public final class EventValidator {

    public static final int MAX_VOICE_DURATION_SEC = 4 * 60 * 60;
    public static final int MAX_SMS_COUNT = 10;
    public static final long MAX_DATA_BYTES = 10L * 1024 * 1024 * 1024;
    public static final int MAX_PADDING_LENGTH = 64 * 1024;
    public static final int IMSI_LENGTH = 15;
    public static final int MSISDN_MIN_LENGTH = 8;
    public static final int MSISDN_MAX_LENGTH = 15;

    public ValidationResult validate(TrafficEvent e) {
        if (e.type() == null) {
            return missing("type");
        }
        if (isBlank(e.msisdn())) {
            return missing("msisdn");
        }
        if (isBlank(e.imsi())) {
            return missing("imsi");
        }
        if (isBlank(e.cellId())) {
            return missing("cellId");
        }
        if (e.padding() == null) {
            return missing("padding");
        }
        if (e.eventId() <= 0) {
            return outOfRange("eventId must be > 0, was " + e.eventId());
        }
        if (!isDigits(e.msisdn()) || e.msisdn().length() < MSISDN_MIN_LENGTH
                || e.msisdn().length() > MSISDN_MAX_LENGTH) {
            return outOfRange("msisdn must be " + MSISDN_MIN_LENGTH + "-" + MSISDN_MAX_LENGTH + " digits");
        }
        if (!isDigits(e.imsi()) || e.imsi().length() != IMSI_LENGTH) {
            return outOfRange("imsi must be exactly " + IMSI_LENGTH + " digits");
        }
        if (e.eventTime() <= 0) {
            return outOfRange("eventTime must be > 0, was " + e.eventTime());
        }
        if (e.eventTime() > e.scheduledSendTime()) {
            return outOfRange("eventTime must not be after scheduledSendTime");
        }
        if (e.padding().length() > MAX_PADDING_LENGTH) {
            return outOfRange("padding longer than " + MAX_PADDING_LENGTH);
        }
        return validateUsage(e);
    }

    private static ValidationResult validateUsage(TrafficEvent e) {
        return switch (e.type()) {
            case VOICE -> {
                if (e.bytes() != 0 || e.smsCount() != 0) {
                    yield inconsistent(EventType.VOICE);
                }
                yield inRange(e.durationSec(), 1, MAX_VOICE_DURATION_SEC)
                        ? new ValidationResult.Valid(e)
                        : outOfRange("durationSec must be 1.." + MAX_VOICE_DURATION_SEC + ", was " + e.durationSec());
            }
            case SMS -> {
                if (e.durationSec() != 0 || e.bytes() != 0) {
                    yield inconsistent(EventType.SMS);
                }
                yield inRange(e.smsCount(), 1, MAX_SMS_COUNT)
                        ? new ValidationResult.Valid(e)
                        : outOfRange("smsCount must be 1.." + MAX_SMS_COUNT + ", was " + e.smsCount());
            }
            case DATA -> {
                if (e.durationSec() != 0 || e.smsCount() != 0) {
                    yield inconsistent(EventType.DATA);
                }
                yield inRange(e.bytes(), 1, MAX_DATA_BYTES)
                        ? new ValidationResult.Valid(e)
                        : outOfRange("bytes must be 1.." + MAX_DATA_BYTES + ", was " + e.bytes());
            }
        };
    }

    private static boolean inRange(long value, long min, long max) {
        return value >= min && value <= max;
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }

    private static boolean isDigits(String s) {
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c < '0' || c > '9') {
                return false;
            }
        }
        return true;
    }

    private static ValidationResult missing(String field) {
        return new ValidationResult.Invalid(RejectReason.MISSING_FIELD, field + " is missing");
    }

    private static ValidationResult outOfRange(String detail) {
        return new ValidationResult.Invalid(RejectReason.OUT_OF_RANGE, detail);
    }

    private static ValidationResult inconsistent(EventType type) {
        return new ValidationResult.Invalid(RejectReason.INCONSISTENT_USAGE,
                "only the usage field of " + type + " may be set");
    }
}
