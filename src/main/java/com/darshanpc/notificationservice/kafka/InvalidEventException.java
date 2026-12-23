package com.darshanpc.notificationservice.kafka;

/** The event can never be processed, so retrying is pointless. */
public class InvalidEventException extends RuntimeException {
    public InvalidEventException(String message, Throwable cause) {
        super(message, cause);
    }
}
