package dev.hpeshwani.evenstream.payment;

import dev.hpeshwani.evenstream.common.MessagingConfiguration;
import dev.hpeshwani.evenstream.common.OutboxConfiguration;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Import;

@SpringBootApplication
@Import({MessagingConfiguration.class, OutboxConfiguration.class})
public class PaymentApplication {

    public static void main(String[] args) {
        SpringApplication.run(PaymentApplication.class, args);
    }
}
