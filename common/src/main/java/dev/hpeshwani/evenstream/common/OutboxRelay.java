package dev.hpeshwani.evenstream.common;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Publishes unsent outbox rows and marks them sent. A crash between the two publishes a row again,
 * so every consumer must ignore repeats.
 */
public class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);
    private static final int BATCH = 200;

    private final JdbcClient jdbc;
    private final KafkaTemplate<Object, Object> kafka;
    private final TransactionTemplate transaction;

    public OutboxRelay(JdbcClient jdbc, KafkaTemplate<Object, Object> kafka, TransactionTemplate transaction) {
        this.jdbc = jdbc;
        this.kafka = kafka;
        this.transaction = transaction;
    }

    private record Row(long id, String key, String topic, String payload) {}

    @Scheduled(fixedDelayString = "${evenstream.outbox.delay:200ms}")
    public void publish() {
        try {
            while (publishBatch() == BATCH) {
                // keep draining while there is a full batch waiting
            }
        } catch (RuntimeException e) {
            log.warn("Could not publish the outbox, will try again: {}", e.toString());
        }
    }

    int publishBatch() {
        Integer published = transaction.execute(status -> {
            // Skip locked lets several relays share the work without sending the same row together.
            List<Row> rows = jdbc.sql("""
                            select id, payment_id::text as key, topic, payload from outbox
                            where published_at is null
                            order by id limit :batch
                            for update skip locked""")
                    .param("batch", BATCH)
                    .query(Row.class)
                    .list();
            var sends = new ArrayList<CompletableFuture<?>>();
            for (Row row : rows) {
                sends.add(kafka.send(row.topic(), row.key(), row.payload()));
            }
            await(sends);
            for (Row row : rows) {
                jdbc.sql("update outbox set published_at = now() where id = :id")
                        .param("id", row.id())
                        .update();
            }
            return rows.size();
        });
        return published == null ? 0 : published;
    }

    private static void await(List<CompletableFuture<?>> sends) {
        try {
            CompletableFuture.allOf(sends.toArray(CompletableFuture[]::new)).get(30, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while publishing", e);
        } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException e) {
            throw new IllegalStateException("Kafka did not confirm the messages", e);
        }
    }
}
