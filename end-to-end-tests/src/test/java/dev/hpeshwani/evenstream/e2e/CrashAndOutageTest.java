package dev.hpeshwani.evenstream.e2e;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.DriverManager;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

class CrashAndOutageTest {

    private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:18");
    private static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.2.2");
    private static final HttpClient HTTP = HttpClient.newHttpClient();
    private static final JsonMapper JSON = JsonMapper.builder().build();

    private static Service bank;
    private static Service payment;
    private static Service settlement;
    private static Service notification;

    @BeforeAll
    static void start() throws Exception {
        POSTGRES.start();
        KAFKA.start();
        try (var connection = DriverManager.getConnection(
                        POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
                var statement = connection.createStatement()) {
            for (var database : List.of("payment", "settlement", "notification")) {
                statement.execute("create database " + database);
            }
        }
        bank = new Service("bank-simulator", List.of());
        payment = new Service("payment-service", infrastructure("payment"));
        var settlementArguments = new ArrayList<>(infrastructure("settlement"));
        settlementArguments.addAll(List.of(
                "--evenstream.settlement.bank-url=" + bank.url(),
                "--evenstream.settlement.bank-timeout=1s",
                "--evenstream.settlement.lease=3s",
                "--evenstream.settlement.first-retry-delay=200ms",
                "--evenstream.settlement.max-retry-delay=1s"));
        settlement = new Service("settlement-service", settlementArguments);
        var notificationArguments = new ArrayList<>(infrastructure("notification"));
        notificationArguments.add("--evenstream.webhooks.url=" + bank.url() + "/demo/webhooks");
        notification = new Service("notification-service", notificationArguments);

        var all = List.of(bank, payment, settlement, notification);
        all.forEach(Service::start);
        all.forEach(Service::awaitHealthy);
    }

    @AfterAll
    static void stop() {
        for (var service : new Service[] {bank, payment, settlement, notification}) {
            if (service != null) {
                service.kill();
            }
        }
        KAFKA.stop();
        POSTGRES.stop();
    }

    @Test
    void killingEachServiceStillPaysEveryPaymentExactlyOnce() throws Exception {
        int before = bankTransfers();
        // The bank is slow and loses a fifth of its answers after moving the money.
        faults("{\"down\":false,\"loseResponses\":0.2,\"delayMillis\":200}");
        var ids = new HashMap<String, String>();
        var victims = List.of(settlement, payment, notification, settlement);

        for (var victim : victims) {
            var keys = new ArrayList<String>();
            for (int i = 0; i < 25; i++) {
                keys.add(UUID.randomUUID().toString());
            }
            for (var key : keys) {
                ids.put(key, pay(key));
            }
            victim.kill();
            victim.start();
            victim.awaitHealthy();
            // A client that lost an answer sends the same request again.
            for (var key : keys) {
                assertThat(pay(key)).isEqualTo(ids.get(key));
            }
        }

        for (var id : ids.values()) {
            awaitStatus(id, "SETTLED");
        }
        faults("{\"down\":false,\"loseResponses\":0,\"delayMillis\":0}");

        assertThat(bankTransfers() - before).isEqualTo(ids.size());
        assertThat(getJson(settlement.url() + "/reconciliation").size()).isZero();
        await().atMost(Duration.ofSeconds(60))
                .untilAsserted(() -> assertThat(delivered(ids.values().stream().toList())).isEqualTo(ids.size()));
    }

    @Test
    void paymentsAcceptedDuringAKafkaOutageFinishAfterIt() throws Exception {
        var docker = KAFKA.getDockerClient();
        var ids = new ArrayList<String>();
        docker.pauseContainerCmd(KAFKA.getContainerId()).exec();
        try {
            for (int i = 0; i < 10; i++) {
                ids.add(pay(UUID.randomUUID().toString()));
            }
            assertThat(status(ids.getFirst())).isEqualTo("PROCESSING");
        } finally {
            docker.unpauseContainerCmd(KAFKA.getContainerId()).exec();
        }
        for (var id : ids) {
            awaitStatus(id, "SETTLED");
        }
    }

    private static List<String> infrastructure(String database) {
        String jdbcUrl = "jdbc:postgresql://%s:%d/%s"
                .formatted(POSTGRES.getHost(), POSTGRES.getMappedPort(5432), database);
        return List.of(
                "--spring.datasource.url=" + jdbcUrl,
                "--spring.datasource.username=" + POSTGRES.getUsername(),
                "--spring.datasource.password=" + POSTGRES.getPassword(),
                "--spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers(),
                "--spring.kafka.consumer.properties[session.timeout.ms]=6000",
                "--spring.kafka.consumer.properties[heartbeat.interval.ms]=2000");
    }

    private static String pay(String key) throws Exception {
        var request = HttpRequest.newBuilder(URI.create(payment.url() + "/payments"))
                .header("Client-Id", "alice")
                .header("Idempotency-Key", key)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("{\"amountCents\":2500,\"currency\":\"CAD\"}"))
                .build();
        var response = HTTP.send(request, HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(202);
        return JSON.readTree(response.body()).get("id").asString();
    }

    private static String status(String id) throws Exception {
        return getJson(payment.url() + "/payments/" + id).get("status").asString();
    }

    private static void awaitStatus(String id, String status) {
        await().atMost(Duration.ofSeconds(90))
                .untilAsserted(() -> assertThat(status(id)).isEqualTo(status));
    }

    private static int bankTransfers() throws Exception {
        return getJson(bank.url() + "/bank/stats").get("transfers").asInt();
    }

    private static void faults(String body) throws Exception {
        var request = HttpRequest.newBuilder(URI.create(bank.url() + "/bank/faults"))
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString(body))
                .build();
        assertThat(HTTP.send(request, HttpResponse.BodyHandlers.discarding()).statusCode())
                .isEqualTo(200);
    }

    private static int delivered(List<String> paymentIds) throws Exception {
        String url = "jdbc:postgresql://%s:%d/notification"
                .formatted(POSTGRES.getHost(), POSTGRES.getMappedPort(5432));
        try (var connection = DriverManager.getConnection(url, POSTGRES.getUsername(), POSTGRES.getPassword());
                var query = connection.prepareStatement(
                        "select count(*) from webhook_deliveries where status = 'DELIVERED' and payment_id::text = any(?)")) {
            query.setArray(1, connection.createArrayOf("text", paymentIds.toArray()));
            try (var rows = query.executeQuery()) {
                rows.next();
                return rows.getInt(1);
            }
        }
    }

    private static JsonNode getJson(String url) throws Exception {
        var request = HttpRequest.newBuilder(URI.create(url))
                .header("Client-Id", "alice")
                .build();
        return JSON.readTree(HTTP.send(request, HttpResponse.BodyHandlers.ofString()).body());
    }
}
