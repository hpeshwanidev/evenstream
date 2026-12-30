package dev.hpeshwani.evenstream.settlement;

import dev.hpeshwani.evenstream.common.Outbox;
import dev.hpeshwani.evenstream.common.PaymentEvent;
import dev.hpeshwani.evenstream.common.Topics;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

/** Every state change of a settlement. */
@Repository
public class Settlements {

    private final JdbcClient jdbc;
    private final Outbox outbox;
    private final SettlementProperties properties;

    public Settlements(JdbcClient jdbc, Outbox outbox, SettlementProperties properties) {
        this.jdbc = jdbc;
        this.outbox = outbox;
        this.properties = properties;
    }

    public record Settlement(
            UUID paymentId, long amountCents, String status, int attempts, String failureReason, OffsetDateTime updatedAt) {}

    /** A repeated request finds the row already there and does nothing. */
    public void accept(PaymentEvent request) {
        jdbc.sql("""
                        insert into settlements (payment_id, client_id, amount_cents, currency, status)
                        values (:id, :client, :amount, :currency, 'PENDING')
                        on conflict (payment_id) do nothing""")
                .param("id", request.paymentId())
                .param("client", request.clientId())
                .param("amount", request.amountCents())
                .param("currency", request.currency())
                .update();
    }

    /** Takes settlements that are due, and any whose worker let its lease run out. */
    public List<Claim> claim(int limit) {
        return jdbc.sql("""
                        update settlements
                        set status = 'IN_FLIGHT',
                            attempts = attempts + 1,
                            lease_id = gen_random_uuid(),
                            lease_until = now() + :lease * interval '1 millisecond',
                            updated_at = now()
                        where payment_id in (
                            select payment_id from settlements
                            where (status = 'PENDING' and next_attempt_at <= now())
                               or (status = 'IN_FLIGHT' and lease_until < now())
                            order by next_attempt_at
                            limit :limit
                            for update skip locked)
                        returning payment_id, client_id, amount_cents, currency, attempts, lease_id""")
                .param("lease", properties.lease().toMillis())
                .param("limit", limit)
                .query(Claim.class)
                .list();
    }

    /**
     * Records the bank's answer and the result event together. Returns false, changing nothing, if
     * this worker no longer holds the lease.
     */
    @Transactional
    public boolean complete(Claim claim, boolean accepted, String reason) {
        int updated = jdbc.sql("""
                        update settlements
                        set status = :status, failure_reason = :reason,
                            lease_id = null, lease_until = null, updated_at = now()
                        where payment_id = :id and status = 'IN_FLIGHT' and lease_id = :lease""")
                .param("status", accepted ? "SETTLED" : "REJECTED")
                .param("reason", reason)
                .param("id", claim.paymentId())
                .param("lease", claim.leaseId())
                .update();
        if (updated == 0) {
            return false;
        }
        var type = accepted ? PaymentEvent.Type.PAYMENT_SETTLED : PaymentEvent.Type.PAYMENT_REJECTED;
        outbox.add(
                Topics.RESULTS,
                PaymentEvent.of(
                        type, claim.paymentId(), claim.clientId(), claim.amountCents(), claim.currency(), reason));
        return true;
    }

    /** The answer is unknown, so try again later or hand over to a person. Never a rejection. */
    public void unclear(Claim claim, String error) {
        boolean giveUp = claim.attempts() >= properties.maxAttempts();
        jdbc.sql("""
                        update settlements
                        set status = :status,
                            failure_reason = :error,
                            next_attempt_at = now() + :delay * interval '1 millisecond',
                            lease_id = null, lease_until = null, updated_at = now()
                        where payment_id = :id and status = 'IN_FLIGHT' and lease_id = :lease""")
                .param("status", giveUp ? "NEEDS_REVIEW" : "PENDING")
                .param("error", error)
                .param("delay", retryDelay(claim.attempts()).toMillis())
                .param("id", claim.paymentId())
                .param("lease", claim.leaseId())
                .update();
    }

    /** Doubles with each attempt up to a ceiling, then picks a point in the upper half at random. */
    Duration retryDelay(int attempts) {
        long ceiling = Math.min(
                properties.maxRetryDelay().toMillis(),
                properties.firstRetryDelay().toMillis() << Math.min(attempts - 1, 20));
        return Duration.ofMillis(ThreadLocalRandom.current().nextLong(ceiling / 2, ceiling + 1));
    }

    public boolean retry(UUID paymentId) {
        return jdbc.sql("""
                        update settlements
                        set status = 'PENDING', attempts = 0, next_attempt_at = now(), updated_at = now()
                        where payment_id = :id and status = 'NEEDS_REVIEW'""")
                        .param("id", paymentId)
                        .update()
                == 1;
    }

    public List<Settlement> findByStatus(String status) {
        return jdbc.sql("""
                        select payment_id, amount_cents, status, attempts, failure_reason, updated_at
                        from settlements where status = :status order by updated_at limit 500""")
                .param("status", status)
                .query(Settlement.class)
                .list();
    }

    public int count(String status) {
        return jdbc.sql("select count(*) from settlements where status = :status")
                .param("status", status)
                .query(Integer.class)
                .single();
    }
}
