package com.example.mvno.common.model;

/** Kind of charging event. Exactly one usage field of {@link TrafficEvent} belongs to each type. */
public enum EventType {
    VOICE,
    SMS,
    DATA
}
