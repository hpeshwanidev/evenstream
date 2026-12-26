package dev.hpeshwani.evenstream.common;

import org.springframework.jdbc.core.simple.JdbcClient;

/** Saves an event in the caller's transaction. {@link OutboxRelay} publishes it later. */
public class Outbox {

    private final JdbcClient jdbc;
    private final EventCodec codec;

    public Outbox(JdbcClient jdbc, EventCodec codec) {
        this.jdbc = jdbc;
        this.codec = codec;
    }

    public void add(String topic, PaymentEvent event) {
        jdbc.sql("""
                        insert into outbox (event_id, payment_id, topic, payload)
                        values (:eventId, :paymentId, :topic, :payload)""")
                .param("eventId", event.eventId())
                .param("paymentId", event.paymentId())
                .param("topic", topic)
                .param("payload", codec.write(event))
                .update();
    }
}
