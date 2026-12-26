package dev.hpeshwani.evenstream.common;

import java.time.Instant;
import java.util.UUID;

/**
 * The one message shape on both topics. {@code reason} is set only when the bank rejects a payment.
 */
public record PaymentEvent(
        UUID eventId,
        Type type,
        int version,
        UUID paymentId,
        String clientId,
        long amountCents,
        String currency,
        Instant occurredAt,
        String reason) {

    public static final int VERSION = 1;

    public enum Type {
        PAYMENT_REQUESTED,
        PAYMENT_SETTLED,
        PAYMENT_REJECTED
    }

    public static PaymentEvent of(Type type, UUID paymentId, String clientId, long amountCents, String currency, String reason) {
        return new PaymentEvent(
                UUID.randomUUID(), type, VERSION, paymentId, clientId, amountCents, currency, Instant.now(), reason);
    }
}
