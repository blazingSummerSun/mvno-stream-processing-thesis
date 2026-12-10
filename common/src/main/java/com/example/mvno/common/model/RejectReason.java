package com.example.mvno.common.model;

/** Why an input record was sent to the {@code dead-letter} topic. */
public enum RejectReason {
    /** Payload is not a decodable {@link TrafficEvent} (bad JSON, unknown enum value, wrong field type). */
    MALFORMED_PAYLOAD,
    /** A required field is null or blank. */
    MISSING_FIELD,
    /** A field value is outside its allowed range or format. */
    OUT_OF_RANGE,
    /** A usage field that does not belong to the event type is set. */
    INCONSISTENT_USAGE,
    /** The subscriber is not in the reference data. */
    UNKNOWN_SUBSCRIBER
}
