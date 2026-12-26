package dev.hpeshwani.evenstream.bank;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.springframework.stereotype.Service;

/**
 * Remembers its answer for every reference, so asking twice never moves money twice. The records
 * are held in memory: the tests crash the pipeline, not the bank.
 */
@Service
public class Bank {

    private final Map<String, Transfer> transfers = new ConcurrentHashMap<>();
    private final AtomicInteger calls = new AtomicInteger();

    public Transfer transfer(String reference, long amountCents, String currency) {
        calls.incrementAndGet();
        Transfer transfer = transfers.computeIfAbsent(reference, key -> decide(key, amountCents, currency));
        if (transfer.amountCents() != amountCents || !transfer.currency().equals(currency)) {
            throw new ReferenceReusedException();
        }
        return transfer;
    }

    public Collection<Transfer> all() {
        return List.copyOf(transfers.values());
    }

    public Stats stats() {
        return new Stats(calls.get(), transfers.size());
    }

    public record Stats(int calls, int transfers) {}

    /** Amounts ending in 13 cents are declined, which gives a rejection that can be repeated at will. */
    private static Transfer decide(String reference, long amountCents, String currency) {
        boolean declined = amountCents % 100 == 13;
        return new Transfer(
                reference,
                amountCents,
                currency,
                declined ? Transfer.Status.REJECTED : Transfer.Status.ACCEPTED,
                declined ? "insufficient funds" : null);
    }
}
