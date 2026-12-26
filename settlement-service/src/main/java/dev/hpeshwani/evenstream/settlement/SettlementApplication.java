package dev.hpeshwani.evenstream.settlement;

import dev.hpeshwani.evenstream.common.MessagingConfiguration;
import dev.hpeshwani.evenstream.common.OutboxConfiguration;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Import;

@SpringBootApplication
@Import({MessagingConfiguration.class, OutboxConfiguration.class})
@EnableConfigurationProperties(SettlementProperties.class)
public class SettlementApplication {

    public static void main(String[] args) {
        SpringApplication.run(SettlementApplication.class, args);
    }
}
