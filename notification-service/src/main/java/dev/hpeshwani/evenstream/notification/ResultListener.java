package dev.hpeshwani.evenstream.notification;

import dev.hpeshwani.evenstream.common.EventCodec;
import dev.hpeshwani.evenstream.common.PaymentEvent;
import dev.hpeshwani.evenstream.common.Topics;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class ResultListener {

    private final JdbcClient jdbc;
    private final EventCodec codec;

    public ResultListener(JdbcClient jdbc, EventCodec codec) {
        this.jdbc = jdbc;
        this.codec = codec;
    }

    @KafkaListener(topics = Topics.RESULTS)
    public void receive(String payload) {
        PaymentEvent event = codec.read(payload);
        jdbc.sql("""
                        insert into webhook_deliveries (event_id, payment_id, payload)
                        values (:event, :payment, :payload)
                        on conflict (event_id) do nothing""")
                .param("event", event.eventId())
                .param("payment", event.paymentId())
                .param("payload", payload)
                .update();
    }
}
