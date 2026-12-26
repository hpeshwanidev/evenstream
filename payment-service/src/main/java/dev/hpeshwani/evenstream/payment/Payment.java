package dev.hpeshwani.evenstream.payment;

import java.time.OffsetDateTime;
import java.util.UUID;

public record Payment(
        UUID id,
        long amountCents,
        String currency,
        String status,
        String failureReason,
        OffsetDateTime createdAt,
        OffsetDateTime completedAt) {}
