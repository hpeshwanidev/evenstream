package dev.hpeshwani.evenstream.notification;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.sun.net.httpserver.HttpServer;
import dev.hpeshwani.evenstream.common.EventCodec;
import dev.hpeshwani.evenstream.common.PaymentEvent;
import dev.hpeshwani.evenstream.common.Topics;
import dev.hpeshwani.evenstream.testsupport.ContainersConfiguration;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

@SpringBootTest(properties = "evenstream.webhooks.first-retry-delay=100ms")
@Import(ContainersConfiguration.class)
class DeliveryTest {

    private record Call(String id, long timestamp, String signature, String body) {}

    private static final List<Call> CALLS = new CopyOnWriteArrayList<>();
    private static final AtomicInteger FAILURES_LEFT = new AtomicInteger(2);
    private static final HttpServer SERVER = startReceiver();

    @DynamicPropertySource
    static void receiver(DynamicPropertyRegistry registry) {
        registry.add("evenstream.webhooks.url", () -> "http://localhost:" + SERVER.getAddress().getPort());
    }

    @AfterAll
    static void stopReceiver() {
        SERVER.stop(0);
    }

    @Autowired
    private JdbcClient jdbc;

    @Autowired
    private KafkaTemplate<Object, Object> kafka;

    @Autowired
    private EventCodec codec;

    @Test
    void retriesUntilTheReceiverAcceptsAndSignsEveryAttempt() throws Exception {
        var event = PaymentEvent.of(PaymentEvent.Type.PAYMENT_SETTLED, UUID.randomUUID(), "alice", 100, "CAD", null);
        String payload = codec.write(event);
        kafka.send(Topics.RESULTS, event.paymentId().toString(), payload).get();
        kafka.send(Topics.RESULTS, event.paymentId().toString(), payload).get();

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> assertThat(jdbc.sql(
                                "select status from webhook_deliveries where event_id = ?")
                        .param(event.eventId())
                        .query(String.class)
                        .optional())
                .contains("DELIVERED"));

        assertThat(CALLS).hasSize(3).allSatisfy(call -> {
            assertThat(call.id()).isEqualTo(event.eventId().toString());
            assertThat(WebhookSignature.verify(
                            "local-development-secret",
                            call.id(),
                            call.timestamp(),
                            call.body(),
                            call.signature(),
                            Instant.now()))
                    .isTrue();
        });
    }

    private static HttpServer startReceiver() {
        try {
            var server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
            server.createContext("/", exchange -> {
                var headers = exchange.getRequestHeaders();
                CALLS.add(new Call(
                        headers.getFirst("Webhook-Id"),
                        Long.parseLong(headers.getFirst("Webhook-Timestamp")),
                        headers.getFirst("Webhook-Signature"),
                        new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8)));
                exchange.sendResponseHeaders(FAILURES_LEFT.getAndDecrement() > 0 ? 500 : 204, -1);
                exchange.close();
            });
            server.start();
            return server;
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }
}
