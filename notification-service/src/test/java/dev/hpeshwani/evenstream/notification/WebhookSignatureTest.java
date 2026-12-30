package dev.hpeshwani.evenstream.notification;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import org.junit.jupiter.api.Test;

class WebhookSignatureTest {

    private final Instant now = Instant.ofEpochSecond(1_000_000);
    private final String signature = WebhookSignature.sign("secret", "id-1", 1_000_000, "{}");

    @Test
    void aGenuineSignatureVerifies() {
        assertThat(WebhookSignature.verify("secret", "id-1", 1_000_000, "{}", signature, now)).isTrue();
    }

    @Test
    void aForgedOrAlteredDeliveryFails() {
        assertThat(WebhookSignature.verify("guess", "id-1", 1_000_000, "{}", signature, now)).isFalse();
        assertThat(WebhookSignature.verify("secret", "id-1", 1_000_000, "{ }", signature, now)).isFalse();
        assertThat(WebhookSignature.verify("secret", "id-2", 1_000_000, "{}", signature, now)).isFalse();
    }

    @Test
    void anOldDeliveryFails() {
        assertThat(WebhookSignature.verify("secret", "id-1", 1_000_000, "{}", signature, now.plusSeconds(600)))
                .isFalse();
    }
}
