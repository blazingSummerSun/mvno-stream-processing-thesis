package com.example.mvno.generator.schedule;

/** Destination of planned events. {@link #send} is asynchronous and must not wait for the acknowledgement. */
public interface EventSink extends AutoCloseable {

    void send(PlannedEvent event);

    /** Waits until every sent event has been acknowledged or has failed. */
    void flush();

    @Override
    void close();
}
