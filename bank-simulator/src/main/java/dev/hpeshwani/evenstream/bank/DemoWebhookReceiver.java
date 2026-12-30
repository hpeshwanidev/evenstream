package dev.hpeshwani.evenstream.bank;

import java.util.List;
import java.util.concurrent.ConcurrentLinkedDeque;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Stands in for the client's webhook endpoint in local runs, so deliveries can be looked at. It
 * lives here only to avoid a fifth process.
 */
@RestController
@RequestMapping("/demo/webhooks")
public class DemoWebhookReceiver {

    private static final int KEEP = 100;

    private final ConcurrentLinkedDeque<Received> latest = new ConcurrentLinkedDeque<>();

    public record Received(String id, String timestamp, String signature, String body) {}

    @PostMapping
    void receive(
            @RequestHeader("Webhook-Id") String id,
            @RequestHeader("Webhook-Timestamp") String timestamp,
            @RequestHeader("Webhook-Signature") String signature,
            @RequestBody String body) {
        latest.addFirst(new Received(id, timestamp, signature, body));
        while (latest.size() > KEEP) {
            latest.pollLast();
        }
    }

    @GetMapping
    List<Received> latest() {
        return List.copyOf(latest);
    }
}
