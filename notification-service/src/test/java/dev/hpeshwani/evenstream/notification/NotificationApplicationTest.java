package dev.hpeshwani.evenstream.notification;

import static org.assertj.core.api.Assertions.assertThat;

import dev.hpeshwani.evenstream.testsupport.ContainersConfiguration;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaAdmin;

@SpringBootTest
@Import(ContainersConfiguration.class)
class NotificationApplicationTest {

    @Autowired
    private JdbcClient jdbc;

    @Autowired
    private KafkaAdmin kafka;

    @Test
    void startsAndReachesPostgresAndKafka() {
        assertThat(jdbc.sql("select 1").query(Integer.class).single()).isEqualTo(1);
        assertThat(kafka.clusterId()).isNotBlank();
    }
}
