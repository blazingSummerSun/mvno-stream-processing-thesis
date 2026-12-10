package com.example.mvno.common.model;

import java.util.Base64;

/**
 * A rejected input record (output topic {@code dead-letter}).
 *
 * @param eventId       event id if the payload could be decoded, otherwise 0
 * @param reason        why the record was rejected
 * @param detail        human-readable detail (which field, which value)
 * @param payloadBase64 the original input bytes, Base64-encoded (kept as a String so the record has value equality)
 */
public record DeadLetter(long eventId, RejectReason reason, String detail, String payloadBase64) {

    public static DeadLetter of(long eventId, RejectReason reason, String detail, byte[] payload) {
        String encoded = payload == null ? "" : Base64.getEncoder().encodeToString(payload);
        return new DeadLetter(eventId, reason, detail, encoded);
    }

    /** The original input bytes. */
    public byte[] payload() {
        return Base64.getDecoder().decode(payloadBase64);
    }
}
