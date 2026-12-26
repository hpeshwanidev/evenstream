package dev.hpeshwani.evenstream.settlement;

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
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

@SpringBootTest(properties = {
    "evenstream.settlement.max-attempts=3",
    "evenstream.settlement.first-retry-delay=50ms",
    "evenstream.settlement.max-retry-delay=100ms",
    "evenstream.settlement.bank-timeout=500ms",
    "evenstream.settlement.lease=2s"
})
@Import(ContainersConfiguration.class)
class SettlementTest {

    private record Answer(int status, String body) {}

    private static final Answer ACCEPTED = new Answer(200, "{\"status\":\"ACCEPTED\"}");
    private static final Answer REJECTED = new Answer(200, "{\"status\":\"REJECTED\",\"reason\":\"no funds\"}");
    private static final Answer FAILING = new Answer(503, "");

    private static final AtomicReference<Function<String, Answer>> BANK = new AtomicReference<>();
    private static final HttpServer SERVER = startBank();

    @DynamicPropertySource
    static void bankUrl(DynamicPropertyRegistry registry) {
        registry.add("evenstream.settlement.bank-url", () -> "http://localhost:" + SERVER.getAddress().getPort());
    }

    @AfterAll
    static void stopBank() {
        SERVER.stop(0);
    }

    @Autowired
    private Settlements settlements;

    @Autowired
    private Reconciliation reconciliation;

    @Autowired
    private JdbcClient jdbc;

    @Autowired
    private KafkaTemplate<Object, Object> kafka;

    @Autowired
    private EventCodec codec;

    @BeforeEach
    void healthyBank() {
        BANK.set(request -> ACCEPTED);
    }

    @Test
    void aRequestSentTwiceSettlesOnceWithOneResult() throws Exception {
        var request = request();
        send(request);
        send(request);
        awaitStatus(request.paymentId(), "SETTLED");
        assertThat(resultsFor(request.paymentId())).isEqualTo(1);
    }

    @Test
    void aRefusalFromTheBankIsARejection() throws Exception {
        BANK.set(body -> REJECTED);
        var request = request();
        send(request);
        awaitStatus(request.paymentId(), "REJECTED");
    }

    @Test
    void noClearAnswerEndsInReviewAndNeverInRejection() throws Exception {
        BANK.set(body -> FAILING);
        var request = request();
        send(request);
        awaitStatus(request.paymentId(), "NEEDS_REVIEW");
        assertThat(resultsFor(request.paymentId())).isZero();

        BANK.set(body -> ACCEPTED);
        assertThat(settlements.retry(request.paymentId())).isTrue();
        awaitStatus(request.paymentId(), "SETTLED");
    }

    @Test
    void aWorkerThatLostItsLeaseCannotOverwriteTheResult() {
        // Stands in for a worker that died after claiming: the row is in flight and its lease is over.
        var id = UUID.randomUUID();
        var stale = UUID.randomUUID();
        jdbc.sql("""
                        insert into settlements
                            (payment_id, client_id, amount_cents, currency, status, attempts, lease_id, lease_until)
                        values (?, 'alice', 100, 'CAD', 'IN_FLIGHT', 1, ?, now() - interval '1 second')""")
                .params(id, stale)
                .update();

        awaitStatus(id, "SETTLED");

        assertThat(settlements.complete(new Claim(id, "alice", 100, "CAD", 1, stale), false, "late")).isFalse();
        assertThat(statusOf(id)).isEqualTo("SETTLED");
        assertThat(resultsFor(id)).isEqualTo(1);
    }

    @Test
    void reconciliationReportsAPlantedMismatch() {
        // The stub bank lists no transfers, so a payment marked settled here is one it never made.
        BANK.set(body -> new Answer(200, "[]"));
        var id = UUID.randomUUID();
        jdbc.sql("""
                        insert into settlements (payment_id, client_id, amount_cents, currency, status)
                        values (?, 'alice', 100, 'CAD', 'SETTLED')""")
                .param(id)
                .update();

        assertThat(reconciliation.run())
                .contains(new Reconciliation.Mismatch(id.toString(), "SETTLED here, unknown to the bank"));

        jdbc.sql("delete from settlements where payment_id = ?").param(id).update();
    }

    private static PaymentEvent request() {
        return PaymentEvent.of(PaymentEvent.Type.PAYMENT_REQUESTED, UUID.randomUUID(), "alice", 100, "CAD", null);
    }

    private void send(PaymentEvent event) throws Exception {
        kafka.send(Topics.REQUESTS, event.paymentId().toString(), codec.write(event)).get();
    }

    private void awaitStatus(UUID id, String status) {
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> assertThat(statusOf(id)).isEqualTo(status));
    }

    private String statusOf(UUID id) {
        return jdbc.sql("select status from settlements where payment_id = ?")
                .param(id)
                .query(String.class)
                .optional()
                .orElse("missing");
    }

    private int resultsFor(UUID id) {
        return jdbc.sql("select count(*) from outbox where payment_id = ?")
                .param(id)
                .query(Integer.class)
                .single();
    }

    private static HttpServer startBank() {
        try {
            var server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
            server.createContext("/", exchange -> {
                var body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                Answer answer = BANK.get().apply(body);
                var bytes = answer.body().getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(answer.status(), bytes.length == 0 ? -1 : bytes.length);
                exchange.getResponseBody().write(bytes);
                exchange.close();
            });
            server.start();
            return server;
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }
}
