package com.example.mvno.generator.schedule;

/**
 * A fully built input record waiting for its intended send time.
 *
 * @param offsetNanos intended send time as offset from the start of the run (t0)
 * @param partition   target partition (key-based, identical to Kafka's default partitioner; explicit for flush)
 * @param timestampMs Kafka record timestamp = event time in milliseconds
 * @param control     true for flush events (not part of the traffic, excluded from send-lag statistics)
 */
public record PlannedEvent(long offsetNanos, int partition, byte[] key, byte[] value, long timestampMs,
                           boolean control) {
}
