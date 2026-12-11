package com.example.mvno.generator.schedule;

/** A batch of planned events handed from the event-building thread to the sender (less queue overhead). */
public record Chunk(PlannedEvent[] events, int size) {

    /** End of the run. */
    public static final Chunk END = new Chunk(new PlannedEvent[0], 0);
}
