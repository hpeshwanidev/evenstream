package dev.hpeshwani.evenstream.e2e;

import static org.awaitility.Awaitility.await;

import java.io.File;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/** One service running in its own JVM. */
final class Service {

    private static final HttpClient HTTP = HttpClient.newHttpClient();

    private final String name;
    private final int port = freePort();
    private final List<String> arguments;
    private Process process;

    Service(String name, List<String> arguments) {
        this.name = name;
        this.arguments = arguments;
    }

    String url() {
        return "http://localhost:" + port;
    }

    void start() {
        var command = new ArrayList<>(List.of(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Xmx256m",
                "-jar",
                System.getProperty("jar." + name),
                "--server.port=" + port));
        command.addAll(arguments);
        try {
            var log = new File("build/logs/" + name + ".log");
            log.getParentFile().mkdirs();
            process = new ProcessBuilder(command)
                    .redirectErrorStream(true)
                    .redirectOutput(ProcessBuilder.Redirect.appendTo(log))
                    .start();
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    void awaitHealthy() {
        var request = HttpRequest.newBuilder(URI.create(url() + "/actuator/health")).build();
        await().atMost(Duration.ofSeconds(90))
                .ignoreExceptions()
                .until(() -> HTTP.send(request, HttpResponse.BodyHandlers.discarding()).statusCode() == 200);
    }

    /** No shutdown hooks and no chance to finish anything, as in a crash. */
    void kill() {
        process.destroyForcibly();
        process.onExit().join();
    }

    private static int freePort() {
        try (var socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }
}
