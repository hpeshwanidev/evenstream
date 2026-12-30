package dev.hpeshwani.evenstream.bank;

import java.util.Collection;
import java.util.concurrent.ThreadLocalRandom;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/bank")
public class BankController {

    private final Bank bank;
    private final Faults faults;

    public BankController(Bank bank, Faults faults) {
        this.bank = bank;
        this.faults = faults;
    }

    public record Request(String reference, long amountCents, String currency) {}

    @PostMapping("/transfers")
    Transfer transfer(@RequestBody Request request) throws InterruptedException {
        if (request.reference() == null || request.currency() == null || request.amountCents() <= 0) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        }
        Faults.Settings now = faults.get();
        Thread.sleep(now.delayMillis());
        if (now.down()) {
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE);
        }
        Transfer transfer = bank.transfer(request.reference(), request.amountCents(), request.currency());
        if (ThreadLocalRandom.current().nextDouble() < now.loseResponses()) {
            throw new ResponseStatusException(HttpStatus.GATEWAY_TIMEOUT);
        }
        return transfer;
    }

    @GetMapping("/transfers")
    Collection<Transfer> transfers() {
        return bank.all();
    }

    @GetMapping("/stats")
    Bank.Stats stats() {
        return bank.stats();
    }

    @PutMapping("/faults")
    Faults.Settings faults(@RequestBody Faults.Settings settings) {
        faults.set(settings);
        return faults.get();
    }

    @ExceptionHandler(ReferenceReusedException.class)
    ProblemDetail reused(ReferenceReusedException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, e.getMessage());
    }
}
