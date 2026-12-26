package dev.hpeshwani.evenstream.payment;

import dev.hpeshwani.evenstream.common.EventCodec;
import dev.hpeshwani.evenstream.common.InvalidEventException;
import dev.hpeshwani.evenstream.common.PaymentEvent;
import dev.hpeshwani.evenstream.common.Topics;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Component
public class ResultListener {

    private final JdbcClient jdbc;
    private final EventCodec codec;

    public ResultListener(JdbcClient jdbc, EventCodec codec) {
        this.jdbc = jdbc;
        this.codec = codec;
    }

    @KafkaListener(topics = Topics.RESULTS)
    @Transactional
    public void apply(String payload) {
        PaymentEvent event = codec.read(payload);
        String status =
                switch (event.type()) {
                    case PAYMENT_SETTLED -> "SETTLED";
                    case PAYMENT_REJECTED -> "REJECTED";
                    case PAYMENT_REQUESTED -> throw new InvalidEventException("A request on the results topic");
                };
        int firstTime = jdbc.sql("insert into processed_events (event_id) values (:id) on conflict do nothing")
                .param("id", event.eventId())
                .update();
        if (firstTime == 1) {
            jdbc.sql("""
                            update payments
                            set status = :status, failure_reason = :reason, completed_at = now()
                            where id = :id and status = 'PROCESSING'""")
                    .param("status", status)
                    .param("reason", event.reason())
                    .param("id", event.paymentId())
                    .update();
        }
    }
}
