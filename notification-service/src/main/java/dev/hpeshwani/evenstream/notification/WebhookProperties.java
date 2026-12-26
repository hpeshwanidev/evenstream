package dev.hpeshwani.evenstream.notification;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/** One endpoint and one signing secret. The default secret is for local runs only. */
@ConfigurationProperties("evenstream.webhooks")
public record WebhookProperties(
        @DefaultValue("http://localhost:8083/demo/webhooks") String url,
        @DefaultValue("local-development-secret") String secret,
        @DefaultValue("5s") Duration timeout,
        @DefaultValue("10") int maxAttempts,
        @DefaultValue("1s") Duration firstRetryDelay,
        @DefaultValue("5m") Duration maxRetryDelay) {}
