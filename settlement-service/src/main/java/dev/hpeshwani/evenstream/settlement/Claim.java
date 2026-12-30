package dev.hpeshwani.evenstream.settlement;

import java.util.UUID;

/** A settlement one worker holds until its lease runs out. */
public record Claim(UUID paymentId, String clientId, long amountCents, String currency, int attempts, UUID leaseId) {}
