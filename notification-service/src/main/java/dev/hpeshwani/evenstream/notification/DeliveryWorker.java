package dev.hpeshwani.evenstream.notification;

import jakarta.annotation.PreDestroy;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Delivery is at least once: receivers should ignore a {@code Webhook-Id} they have already seen. */
@Component
public class DeliveryWorker {

    private static final int BATCH = 20;

    private final JdbcClient jdbc;
    private final WebhookProperties properties;
    private final HttpClient http;
    private final ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor();

    public DeliveryWorker(JdbcClient jdbc, WebhookProperties properties) {
        this.jdbc = jdbc;
        this.properties = properties;
        this.http = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(properties.timeout())
                .build();
    }

    private record Delivery(UUID eventId, String payload, int attempts) {}

    @Scheduled(fixedDelayString = "${evenstream.webhooks.poll:200ms}")
    public void poll() throws InterruptedException {
        while (deliverBatch() == BATCH) {
            // keep going while a full batch is waiting
        }
    }

    private int deliverBatch() throws InterruptedException {
        // Pushing next_attempt_at into the future is the lease: a crashed worker's rows come due again.
        List<Delivery> due = jdbc.sql("""
                        update webhook_deliveries
                        set attempts = attempts + 1,
                            next_attempt_at = now() + :lease * interval '1 millisecond'
                        where event_id in (
                            select event_id from webhook_deliveries
                            where status = 'PENDING' and next_attempt_at <= now()
                            order by next_attempt_at
                            limit :batch
                            for update skip locked)
                        returning event_id, payload, attempts""")
                .param("lease", properties.timeout().multipliedBy(3).toMillis())
                .param("batch", BATCH)
                .query(Delivery.class)
                .list();
        threads.invokeAll(due.stream()
                .map(delivery -> Executors.callable(() -> deliver(delivery)))
                .toList());
        return due.size();
    }

    private void deliver(Delivery delivery) {
        String id = delivery.eventId().toString();
        long timestamp = Instant.now().getEpochSecond();
        var request = HttpRequest.newBuilder(URI.create(properties.url()))
                .timeout(properties.timeout())
                .header("Content-Type", "application/json")
                .header("Webhook-Id", id)
                .header("Webhook-Timestamp", Long.toString(timestamp))
                .header("Webhook-Signature", WebhookSignature.sign(properties.secret(), id, timestamp, delivery.payload()))
                .POST(HttpRequest.BodyPublishers.ofString(delivery.payload()))
                .build();
        try {
            int status = http.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
            if (status / 100 == 2) {
                jdbc.sql("""
                                update webhook_deliveries
                                set status = 'DELIVERED', delivered_at = now(), last_error = null
                                where event_id = :id""")
                        .param("id", delivery.eventId())
                        .update();
            } else {
                failed(delivery, "HTTP " + status);
            }
        } catch (java.io.IOException e) {
            failed(delivery, e.getClass().getSimpleName());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void failed(Delivery delivery, String error) {
        long delay = Math.min(
                properties.maxRetryDelay().toMillis(),
                properties.firstRetryDelay().toMillis() << Math.min(delivery.attempts() - 1, 20));
        jdbc.sql("""
                        update webhook_deliveries
                        set status = :status, last_error = :error,
                            next_attempt_at = now() + :delay * interval '1 millisecond'
                        where event_id = :id and status = 'PENDING'""")
                .param("status", delivery.attempts() >= properties.maxAttempts() ? "FAILED" : "PENDING")
                .param("error", error)
                .param("delay", Duration.ofMillis(delay).toMillis())
                .param("id", delivery.eventId())
                .update();
    }

    @PreDestroy
    void stop() {
        threads.shutdown();
    }
}
