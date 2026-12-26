package dev.hpeshwani.evenstream.payment;

import dev.hpeshwani.evenstream.common.Outbox;
import dev.hpeshwani.evenstream.common.PaymentEvent;
import dev.hpeshwani.evenstream.common.Topics;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class PaymentService {

    private static final String COLUMNS =
            "id, amount_cents, currency, status, failure_reason, created_at, completed_at";

    private final JdbcClient jdbc;
    private final Outbox outbox;

    public PaymentService(JdbcClient jdbc, Outbox outbox) {
        this.jdbc = jdbc;
        this.outbox = outbox;
    }

    /** Saves the payment and its event together, or returns the payment this key already made. */
    @Transactional
    public Payment create(String clientId, String idempotencyKey, long amountCents, String currency) {
        var id = UUID.randomUUID();
        String hash = hash(amountCents, currency);
        // A concurrent request with the same key waits here until the first one commits.
        int inserted = jdbc.sql("""
                        insert into payments
                            (id, client_id, idempotency_key, request_hash, amount_cents, currency, status)
                        values (:id, :client, :key, :hash, :amount, :currency, 'PROCESSING')
                        on conflict (client_id, idempotency_key) do nothing""")
                .param("id", id)
                .param("client", clientId)
                .param("key", idempotencyKey)
                .param("hash", hash)
                .param("amount", amountCents)
                .param("currency", currency)
                .update();
        if (inserted == 1) {
            outbox.add(
                    Topics.REQUESTS,
                    PaymentEvent.of(PaymentEvent.Type.PAYMENT_REQUESTED, id, clientId, amountCents, currency, null));
            return find(clientId, id).orElseThrow();
        }
        var existing = jdbc.sql("""
                        select id, request_hash from payments
                        where client_id = :client and idempotency_key = :key""")
                .param("client", clientId)
                .param("key", idempotencyKey)
                .query(Existing.class)
                .single();
        if (!existing.requestHash().equals(hash)) {
            throw new IdempotencyConflictException();
        }
        return find(clientId, existing.id()).orElseThrow();
    }

    public Optional<Payment> find(String clientId, UUID id) {
        return jdbc.sql("select " + COLUMNS + " from payments where id = :id and client_id = :client")
                .param("id", id)
                .param("client", clientId)
                .query(Payment.class)
                .optional();
    }

    private record Existing(UUID id, String requestHash) {}

    private static String hash(long amountCents, String currency) {
        try {
            var digest = MessageDigest.getInstance("SHA-256");
            return HexFormat.of()
                    .formatHex(digest.digest((amountCents + "|" + currency).getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
