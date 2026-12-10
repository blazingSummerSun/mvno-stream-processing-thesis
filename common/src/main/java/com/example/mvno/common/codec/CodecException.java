package com.example.mvno.common.codec;

/** Thrown when bytes cannot be decoded into the requested type (or a value cannot be encoded). */
public class CodecException extends RuntimeException {

    public CodecException(String message, Throwable cause) {
        super(message, cause);
    }
}
