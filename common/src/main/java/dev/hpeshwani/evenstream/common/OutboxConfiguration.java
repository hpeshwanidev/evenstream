package dev.hpeshwani.evenstream.common;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.binder.MeterBinder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.transaction.support.TransactionTemplate;

@Configuration(proxyBeanMethods = false)
@EnableScheduling
public class OutboxConfiguration {

    @Bean
    Outbox outbox(JdbcClient jdbc, EventCodec codec) {
        return new Outbox(jdbc, codec);
    }

    /** How long the oldest unsent event has been waiting. It climbs when Kafka is unreachable. */
    @Bean
    MeterBinder outboxAge(JdbcClient jdbc) {
        return meters -> Gauge.builder("evenstream.outbox.oldest.seconds", () -> jdbc.sql("""
                        select coalesce(extract(epoch from now() - min(created_at)), 0)
                        from outbox where published_at is null""")
                        .query(Double.class)
                        .single())
                .register(meters);
    }

    @Bean
    OutboxRelay outboxRelay(JdbcClient jdbc, KafkaTemplate<Object, Object> kafka, TransactionTemplate transaction) {
        return new OutboxRelay(jdbc, kafka, transaction);
    }
}
