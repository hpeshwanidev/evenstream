package dev.hpeshwani.evenstream.common;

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

    @Bean
    OutboxRelay outboxRelay(JdbcClient jdbc, KafkaTemplate<Object, Object> kafka, TransactionTemplate transaction) {
        return new OutboxRelay(jdbc, kafka, transaction);
    }
}
