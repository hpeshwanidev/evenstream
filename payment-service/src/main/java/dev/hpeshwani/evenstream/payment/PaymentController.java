package dev.hpeshwani.evenstream.payment;

import java.net.URI;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/**
 * The {@code Client-Id} header stands in for authentication, which this project leaves out.
 */
@RestController
@RequestMapping("/payments")
public class PaymentController {

    private static final long MAX_AMOUNT_CENTS = 100_000_000L;

    private final PaymentService payments;

    public PaymentController(PaymentService payments) {
        this.payments = payments;
    }

    public record NewPayment(Long amountCents, String currency) {}

    @PostMapping
    ResponseEntity<Payment> create(
            @RequestHeader("Client-Id") String clientId,
            @RequestHeader("Idempotency-Key") String idempotencyKey,
            @RequestBody NewPayment request) {
        requireText("Client-Id", clientId);
        requireText("Idempotency-Key", idempotencyKey);
        if (request.amountCents() == null
                || request.amountCents() <= 0
                || request.amountCents() > MAX_AMOUNT_CENTS) {
            throw badRequest("amountCents must be between 1 and " + MAX_AMOUNT_CENTS);
        }
        if (!"CAD".equals(request.currency())) {
            throw badRequest("currency must be CAD");
        }
        Payment payment = payments.create(clientId, idempotencyKey, request.amountCents(), request.currency());
        return ResponseEntity.accepted()
                .location(URI.create("/payments/" + payment.id()))
                .body(payment);
    }

    @GetMapping("/{id}")
    Payment find(@RequestHeader("Client-Id") String clientId, @PathVariable("id") UUID id) {
        return payments.find(clientId, id)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
    }

    @ExceptionHandler(IdempotencyConflictException.class)
    ProblemDetail conflict(IdempotencyConflictException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, e.getMessage());
    }

    private static void requireText(String header, String value) {
        if (value.isBlank() || value.length() > 100) {
            throw badRequest(header + " must be 1 to 100 characters");
        }
    }

    private static ResponseStatusException badRequest(String detail) {
        return new ResponseStatusException(HttpStatus.BAD_REQUEST, detail);
    }
}
