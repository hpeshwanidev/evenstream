package dev.hpeshwani.evenstream.settlement;

import java.util.List;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** For an operator. It has no authentication, so Compose publishes it on localhost only. */
@RestController
@RequestMapping("/settlements")
public class SettlementController {

    private final Settlements settlements;

    public SettlementController(Settlements settlements) {
        this.settlements = settlements;
    }

    @GetMapping
    List<Settlements.Settlement> list(@RequestParam(name = "status", defaultValue = "NEEDS_REVIEW") String status) {
        return settlements.findByStatus(status);
    }

    @PostMapping("/{paymentId}/retry")
    ResponseEntity<Void> retry(@PathVariable("paymentId") UUID paymentId) {
        return new ResponseEntity<>(settlements.retry(paymentId) ? HttpStatus.ACCEPTED : HttpStatus.CONFLICT);
    }
}
