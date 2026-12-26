package dev.hpeshwani.evenstream.settlement;

import java.util.List;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class ReconciliationController {

    private final Reconciliation reconciliation;

    public ReconciliationController(Reconciliation reconciliation) {
        this.reconciliation = reconciliation;
    }

    @GetMapping("/reconciliation")
    List<Reconciliation.Mismatch> run() {
        return reconciliation.run();
    }
}
