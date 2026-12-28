package dev.hpeshwani.evenstream.payment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.hpeshwani.evenstream.common.EventCodec;
import dev.hpeshwani.evenstream.common.PaymentEvent;
import dev.hpeshwani.evenstream.common.Topics;
import dev.hpeshwani.evenstream.testsupport.ContainersConfiguration;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import(ContainersConfiguration.class)
class PaymentApiTest {

    private final HttpClient http = HttpClient.newHttpClient();

    @LocalServerPort
    private int port;

    @Autowired
    private JdbcClient jdbc;

    @Autowired
    private KafkaTemplate<Object, Object> kafka;

    @Autowired
    private EventCodec codec;

    @Autowired
    private JsonMapper json;

    @Test
    void sameRequestSentManyTimesAtOnceCreatesOnePayment() throws Exception {
        var key = UUID.randomUUID().toString();
        try (var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            var calls = IntStream.range(0, 100)
                    .mapToObj(i -> threads.submit(() -> post("alice", key, 2500)))
                    .toList();
            var ids = new java.util.HashSet<String>();
            for (var call : calls) {
                HttpResponse<String> response = call.get();
                assertThat(response.statusCode()).isEqualTo(202);
                ids.add(json.readTree(response.body()).get("id").asString());
            }
            assertThat(ids).hasSize(1);
        }
        assertThat(count("select count(*) from payments where idempotency_key = ?", key)).isEqualTo(1);
        assertThat(count("""
                        select count(*) from outbox o join payments p on p.id = o.payment_id
                        where p.idempotency_key = ?""", key))
                .isEqualTo(1);
    }

    @Test
    void sameKeyWithDifferentDetailsIsRefused() throws Exception {
        var key = UUID.randomUUID().toString();
        assertThat(post("alice", key, 100).statusCode()).isEqualTo(202);
        assertThat(post("alice", key, 200).statusCode()).isEqualTo(409);
    }

    @Test
    void badAmountIsRefused() throws Exception {
        assertThat(post("alice", UUID.randomUUID().toString(), 0).statusCode()).isEqualTo(400);
    }

    @Test
    void anotherClientCannotReadThePayment() throws Exception {
        var id = create("alice", 100).get("id").asString();
        assertThat(get("alice", id).statusCode()).isEqualTo(200);
        assertThat(get("mallory", id).statusCode()).isEqualTo(404);
    }

    @Test
    void outboxIsPublished() throws Exception {
        var id = UUID.fromString(create("alice", 100).get("id").asString());
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> assertThat(count(
                        "select count(*) from outbox where payment_id = ? and published_at is not null", id))
                .isEqualTo(1));
    }

    @Test
    void aRepeatedResultChangesNothing() throws Exception {
        var id = UUID.fromString(create("alice", 100).get("id").asString());
        var settled = PaymentEvent.of(PaymentEvent.Type.PAYMENT_SETTLED, id, "alice", 100, "CAD", null);
        var lateRejection = PaymentEvent.of(PaymentEvent.Type.PAYMENT_REJECTED, id, "alice", 100, "CAD", "late");

        for (var event : List.of(settled, settled, lateRejection)) {
            kafka.send(Topics.RESULTS, id.toString(), codec.write(event)).get();
        }

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> assertThat(count(
                        "select count(*) from processed_events where event_id in (?, ?)",
                        settled.eventId(), lateRejection.eventId()))
                .isEqualTo(2));
        assertThat(json.readTree(get("alice", id.toString()).body()).get("status").asString())
                .isEqualTo("SETTLED");
    }

    @Test
    void anUnreadableMessageDoesNotBlockTheNextOne() throws Exception {
        var id = UUID.fromString(create("alice", 100).get("id").asString());
        var settled = PaymentEvent.of(PaymentEvent.Type.PAYMENT_SETTLED, id, "alice", 100, "CAD", null);

        kafka.send(Topics.RESULTS, id.toString(), "not json").get();
        kafka.send(Topics.RESULTS, id.toString(), codec.write(settled)).get();

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> assertThat(count(
                        "select count(*) from payments where id = ? and status = 'SETTLED'", id))
                .isEqualTo(1));
    }

    private int count(String sql, Object... params) {
        return jdbc.sql(sql).params(params).query(Integer.class).single();
    }

    private JsonNode create(String client, long amount) throws Exception {
        return json.readTree(post(client, UUID.randomUUID().toString(), amount).body());
    }

    private HttpResponse<String> post(String client, String key, long amount) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/payments"))
                .header("Client-Id", client)
                .header("Idempotency-Key", key)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(
                        "{\"amountCents\":" + amount + ",\"currency\":\"CAD\"}"))
                .build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> get(String client, String id) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/payments/" + id))
                .header("Client-Id", client)
                .build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }
}
