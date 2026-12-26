package dev.hpeshwani.evenstream.common;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;
import tools.jackson.databind.json.JsonMapper;

@Configuration(proxyBeanMethods = false)
public class MessagingConfiguration {

    @Bean
    EventCodec eventCodec(JsonMapper json) {
        return new EventCodec(json);
    }

    @Bean
    KafkaAdmin.NewTopics paymentTopics() {
        return new KafkaAdmin.NewTopics(
                topic(Topics.REQUESTS),
                topic(Topics.RESULTS),
                topic(Topics.REQUESTS + Topics.DEAD_LETTER_SUFFIX),
                topic(Topics.RESULTS + Topics.DEAD_LETTER_SUFFIX));
    }

    /**
     * Unreadable messages go to the dead-letter topic at once. Anything else, such as the database
     * being down, is retried without limit, because the message itself is fine.
     */
    @Bean
    DefaultErrorHandler errorHandler(KafkaOperations<Object, Object> kafka) {
        var recoverer = new DeadLetterPublishingRecoverer(
                kafka,
                (record, exception) ->
                        new TopicPartition(record.topic() + Topics.DEAD_LETTER_SUFFIX, record.partition()));
        var handler = new DefaultErrorHandler(recoverer, new FixedBackOff(1000, FixedBackOff.UNLIMITED_ATTEMPTS));
        handler.addNotRetryableExceptions(InvalidEventException.class);
        return handler;
    }

    private static NewTopic topic(String name) {
        return TopicBuilder.name(name).partitions(Topics.PARTITIONS).replicas(1).build();
    }
}
