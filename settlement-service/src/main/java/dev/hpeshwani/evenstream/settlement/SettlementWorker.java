package dev.hpeshwani.evenstream.settlement;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Calls the bank from virtual threads, with a fixed limit on how many calls are open at once. The
 * payment ID is the bank reference, so a repeated call returns the first answer.
 */
@Component
public class SettlementWorker {

    private static final Logger log = LoggerFactory.getLogger(SettlementWorker.class);

    private final Settlements settlements;
    private final BankClient bank;
    private final Semaphore slots;
    private final ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor();

    public SettlementWorker(
            Settlements settlements, BankClient bank, SettlementProperties properties, MeterRegistry meters) {
        this.settlements = settlements;
        this.bank = bank;
        this.slots = new Semaphore(properties.maxConcurrentCalls());
        Gauge.builder("evenstream.settlements.needs.review", () -> settlements.count("NEEDS_REVIEW"))
                .register(meters);
    }

    @Scheduled(fixedDelayString = "${evenstream.settlement.poll:100ms}")
    public void poll() {
        // Claim only what can start now, so no lease runs down while a claim waits in a queue.
        int free = slots.drainPermits();
        if (free == 0) {
            return;
        }
        int started = 0;
        try {
            for (Claim claim : settlements.claim(free)) {
                threads.execute(() -> {
                    try {
                        settle(claim);
                    } finally {
                        slots.release();
                    }
                });
                started++;
            }
        } finally {
            slots.release(free - started);
        }
    }

    void settle(Claim claim) {
        BankClient.Transfer transfer;
        try {
            transfer = bank.transfer(claim.paymentId().toString(), claim.amountCents(), claim.currency());
        } catch (RuntimeException e) {
            log.info("No clear answer for payment {} on attempt {}: {}", claim.paymentId(), claim.attempts(), e.toString());
            settlements.unclear(claim, e.getClass().getSimpleName());
            return;
        }
        switch (transfer == null ? "" : String.valueOf(transfer.status())) {
            case "ACCEPTED" -> settlements.complete(claim, true, null);
            case "REJECTED" -> settlements.complete(claim, false, transfer.reason());
            default -> settlements.unclear(claim, "Unrecognised bank answer");
        }
    }

    @PreDestroy
    void stop() {
        threads.shutdown();
    }
}
