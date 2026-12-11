package com.example.mvno.generator.schedule;

import org.apache.kafka.common.utils.Utils;

/**
 * Key-based partition choice, the same formula as Kafka's built-in partitioner for keyed records
 * (murmur2 of the serialized key, made positive, modulo the partition count). The generator computes the
 * partition itself so that it can report the load per partition and send flush events to every partition.
 */
public final class Partitioning {

    private Partitioning() {
    }

    public static int partitionOf(byte[] keyBytes, int partitions) {
        return Utils.toPositive(Utils.murmur2(keyBytes)) % partitions;
    }
}
