package dev.hpeshwani.evenstream.settlement;

import java.net.http.HttpClient;
import java.util.List;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

@Component
public class BankClient {

    private final RestClient http;

    public BankClient(SettlementProperties properties) {
        var factory = new JdkClientHttpRequestFactory(HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(properties.bankTimeout())
                .build());
        factory.setReadTimeout(properties.bankTimeout());
        this.http = RestClient.builder()
                .baseUrl(properties.bankUrl())
                .requestFactory(factory)
                .build();
    }

    public record Transfer(String reference, Long amountCents, String currency, String status, String reason) {}

    private record Request(String reference, long amountCents, String currency) {}

    public Transfer transfer(String reference, long amountCents, String currency) {
        return http.post()
                .uri("/bank/transfers")
                .body(new Request(reference, amountCents, currency))
                .retrieve()
                .body(Transfer.class);
    }

    public List<Transfer> transfers() {
        return http.get()
                .uri("/bank/transfers")
                .retrieve()
                .body(new ParameterizedTypeReference<List<Transfer>>() {});
    }
}
