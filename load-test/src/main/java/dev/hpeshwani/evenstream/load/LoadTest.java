package dev.hpeshwani.evenstream.load;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Sends payments to a running stack, waits for each to finish and prints what it measured. Times
 * come from the payment service's own clock, from saved to completed.
 *
 * <p>Arguments: number of payments (default 2000), requests open at once (default 50), base URL.
 */
public final class LoadTest {

    private static final HttpClient HTTP = HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(5))
            .build();
    private static final JsonMapper JSON = JsonMapper.builder().build();

    private LoadTest() {}

    private record Times(OffsetDateTime created, OffsetDateTime completed) {
        long millis() {
            return Duration.between(created, completed).toMillis();
        }
    }

    public static void main(String[] args) throws Exception {
        int payments = args.length > 0 ? Integer.parseInt(args[0]) : 2000;
        int concurrency = args.length > 1 ? Integer.parseInt(args[1]) : 50;
        String url = args.length > 2 ? args[2] : "http://localhost:8080";

        List<String> ids = send(url, payments, concurrency);
        List<Times> times = awaitAll(url, ids, concurrency);

        var latencies = new ArrayList<>(times.stream().map(Times::millis).toList());
        Collections.sort(latencies);
        var first = times.stream().map(Times::created).min(OffsetDateTime::compareTo).orElseThrow();
        var last = times.stream().map(Times::completed).max(OffsetDateTime::compareTo).orElseThrow();
        double seconds = Duration.between(first, last).toMillis() / 1000.0;

        System.out.printf("payments: %d, open requests: %d%n", payments, concurrency);
        System.out.printf("first saved to last completed: %.1f s (%.0f payments/s)%n", seconds, payments / seconds);
        System.out.printf(
                "saved to completed: median %d ms, 95th percentile %d ms, slowest %d ms%n",
                percentile(latencies, 50), percentile(latencies, 95), latencies.getLast());
    }

    private static long percentile(List<Long> sorted, int percent) {
        return sorted.get((int) Math.ceil(sorted.size() * percent / 100.0) - 1);
    }

    private static List<String> send(String url, int payments, int concurrency)
            throws InterruptedException, ExecutionException {
        var open = new Semaphore(concurrency);
        try (var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            var calls = new ArrayList<Future<String>>();
            for (int i = 0; i < payments; i++) {
                open.acquire();
                calls.add(threads.submit(() -> {
                    try {
                        return create(url);
                    } finally {
                        open.release();
                    }
                }));
            }
            var ids = new ArrayList<String>();
            for (var call : calls) {
                ids.add(call.get());
            }
            return ids;
        }
    }

    private static String create(String url) throws IOException, InterruptedException {
        var request = HttpRequest.newBuilder(URI.create(url + "/payments"))
                .header("Client-Id", "load-test")
                .header("Idempotency-Key", UUID.randomUUID().toString())
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("{\"amountCents\":2500,\"currency\":\"CAD\"}"))
                .build();
        HttpResponse<String> response = HTTP.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 202) {
            throw new IllegalStateException("Payment refused: " + response.statusCode());
        }
        return JSON.readTree(response.body()).get("id").asString();
    }

    private static List<Times> awaitAll(String url, List<String> ids, int concurrency)
            throws InterruptedException, ExecutionException {
        var open = new Semaphore(concurrency);
        var deadline = System.nanoTime() + Duration.ofMinutes(5).toNanos();
        try (var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            var calls = new ArrayList<Future<Times>>();
            for (String id : ids) {
                calls.add(threads.submit(() -> {
                    while (System.nanoTime() < deadline) {
                        open.acquire();
                        JsonNode payment;
                        try {
                            payment = find(url, id);
                        } finally {
                            open.release();
                        }
                        if (!"PROCESSING".equals(payment.get("status").asString())) {
                            return new Times(
                                    OffsetDateTime.parse(payment.get("createdAt").asString()),
                                    OffsetDateTime.parse(payment.get("completedAt").asString()));
                        }
                        Thread.sleep(500);
                    }
                    throw new IllegalStateException("Payment did not finish: " + id);
                }));
            }
            var times = new ArrayList<Times>();
            for (var call : calls) {
                times.add(call.get());
            }
            return times;
        }
    }

    private static JsonNode find(String url, String id) throws IOException, InterruptedException {
        var request = HttpRequest.newBuilder(URI.create(url + "/payments/" + id))
                .header("Client-Id", "load-test")
                .build();
        return JSON.readTree(HTTP.send(request, HttpResponse.BodyHandlers.ofString()).body());
    }
}
