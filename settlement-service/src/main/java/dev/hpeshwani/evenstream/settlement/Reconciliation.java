package dev.hpeshwani.evenstream.settlement;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Compares every settlement with the bank's records. It only reports: which side is right is a
 * question for a person.
 */
@Component
public class Reconciliation {

    private static final Logger log = LoggerFactory.getLogger(Reconciliation.class);

    private final JdbcClient jdbc;
    private final BankClient bank;
    private final AtomicInteger lastMismatches = new AtomicInteger();

    public Reconciliation(JdbcClient jdbc, BankClient bank, MeterRegistry meters) {
        this.jdbc = jdbc;
        this.bank = bank;
        Gauge.builder("evenstream.reconciliation.mismatches", lastMismatches, AtomicInteger::get)
                .register(meters);
    }

    public record Mismatch(String reference, String problem) {}

    private record Ours(UUID paymentId, long amountCents, String status) {}

    @Scheduled(
            initialDelayString = "${evenstream.reconciliation.every:60s}",
            fixedDelayString = "${evenstream.reconciliation.every:60s}")
    public List<Mismatch> run() {
        // Our side is read first: anything already final here must already be at the bank.
        List<Ours> ours = jdbc.sql("select payment_id, amount_cents, status from settlements")
                .query(Ours.class)
                .list();
        Map<String, BankClient.Transfer> theirs = bank.transfers().stream()
                .collect(Collectors.toMap(BankClient.Transfer::reference, Function.identity()));

        var mismatches = new ArrayList<Mismatch>();
        for (Ours settlement : ours) {
            String reference = settlement.paymentId().toString();
            BankClient.Transfer transfer = theirs.remove(reference);
            String expected =
                    switch (settlement.status()) {
                        case "SETTLED" -> "ACCEPTED";
                        case "REJECTED" -> "REJECTED";
                        default -> null; // still being worked out
                    };
            if (transfer != null && transfer.amountCents() != settlement.amountCents()) {
                mismatches.add(new Mismatch(reference, "amounts differ"));
            } else if (expected != null && transfer == null) {
                mismatches.add(new Mismatch(reference, settlement.status() + " here, unknown to the bank"));
            } else if (expected != null && !expected.equals(transfer.status())) {
                mismatches.add(new Mismatch(reference, settlement.status() + " here, " + transfer.status() + " at the bank"));
            }
        }
        // A settlement created after the first read is not a stranger, so check again before reporting.
        for (String reference : theirs.keySet()) {
            if (!exists(reference)) {
                mismatches.add(new Mismatch(reference, "at the bank, unknown here"));
            }
        }
        lastMismatches.set(mismatches.size());
        if (!mismatches.isEmpty()) {
            log.warn("Reconciliation found {} mismatches, first: {}", mismatches.size(), mismatches.getFirst());
        }
        return mismatches;
    }

    private boolean exists(String reference) {
        return jdbc.sql("select count(*) from settlements where payment_id::text = :reference")
                        .param("reference", reference)
                        .query(Integer.class)
                        .single()
                > 0;
    }
}
