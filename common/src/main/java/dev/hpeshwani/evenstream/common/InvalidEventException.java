package dev.hpeshwani.evenstream.common;

/** A message that can never be processed, so retrying it would only block the ones behind it. */
public class InvalidEventException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public InvalidEventException(String message) {
        super(message);
    }

    public InvalidEventException(String message, Throwable cause) {
        super(message, cause);
    }
}
