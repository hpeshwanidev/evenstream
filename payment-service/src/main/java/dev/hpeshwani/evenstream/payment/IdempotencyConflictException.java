package dev.hpeshwani.evenstream.payment;

public class IdempotencyConflictException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public IdempotencyConflictException() {
        super("This idempotency key was already used with different details");
    }
}
