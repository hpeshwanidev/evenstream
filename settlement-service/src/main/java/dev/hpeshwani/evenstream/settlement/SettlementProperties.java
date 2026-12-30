package dev.hpeshwani.evenstream.settlement;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties("evenstream.settlement")
public record SettlementProperties(
        @DefaultValue("http://localhost:8083") String bankUrl,
        @DefaultValue("2s") Duration bankTimeout,
        @DefaultValue("30s") Duration lease,
        @DefaultValue("20") int maxAttempts,
        @DefaultValue("1s") Duration firstRetryDelay,
        @DefaultValue("60s") Duration maxRetryDelay,
        @DefaultValue("32") int maxConcurrentCalls) {

    public SettlementProperties {
        if (lease.compareTo(bankTimeout.multipliedBy(2)) < 0) {
            throw new IllegalArgumentException("The lease must be at least twice the bank timeout");
        }
    }
}
