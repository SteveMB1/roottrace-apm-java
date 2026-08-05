package io.roottrace.apm.example;

import io.roottrace.apm.ApmConfig;
import io.roottrace.apm.Counter;
import io.roottrace.apm.Gauge;
import io.roottrace.apm.RootTraceApm;
import io.roottrace.apm.Span;
import io.roottrace.apm.Timer;
import io.roottrace.apm.Transaction;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;
import java.util.Random;

/** Fake workload demonstrating the RootTrace APM instruments. */
public final class Example {

    // The span resources exist only for their close() timing side effect.
    @SuppressWarnings("try")
    public static void main(String[] args) throws InterruptedException {
        String apiUrl = System.getenv().getOrDefault("ROOTTRACE_API_URL",
                "http://localhost:8000/api");
        RootTraceApm.init(ApmConfig.builder()
                .service("example-app")
                .serviceVersion("1.2.3")
                .token(System.getenv().getOrDefault("ROOTTRACE_APM_TOKEN", "rtc_example"))
                .apiUrl(apiUrl)
                .intervalSeconds(5)
                .build());

        Counter orders = RootTraceApm.counter("orders.processed");
        Timer checkout = RootTraceApm.timer("http.request.duration",
                Map.of("endpoint", "/checkout"), "ms");
        Gauge queueDepth = RootTraceApm.gauge("queue.depth", Map.of("queue", "orders"), null);
        HttpClient http = RootTraceApm.wrap(HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(2))
                .build());

        Random random = new Random();
        for (int i = 0; i < 20; i++) {
            // A transaction per fake request, with a DB span and an outbound
            // HTTP call that the wrapped client times (and tags with a
            // traceparent header, since a transaction is active).
            try (Transaction tx = RootTraceApm.startTransaction("GET /checkout", "request")) {
                try (Span db = tx.startSpan("SELECT orders", "db", "postgresql")) {
                    Thread.sleep(random.nextInt(40) + 10);
                }
                try {
                    http.send(HttpRequest.newBuilder(URI.create(apiUrl + "/health"))
                                    .timeout(Duration.ofSeconds(2)).build(),
                            HttpResponse.BodyHandlers.discarding());
                } catch (IOException e) {
                    // The endpoint may be down; the wrapper already recorded it.
                }
                if (i % 7 == 6) {
                    tx.captureException(new IllegalStateException("payment declined"));
                }
            }
            orders.add();
            queueDepth.set(random.nextInt(50));
        }

        try (Timer.Span span = checkout.start()) {
            Thread.sleep(15); // a timer outside any transaction still works
        }

        // Explicit capture of a handled exception, outside a transaction.
        RootTraceApm.captureException(
                new UnsupportedOperationException("gift cards are not implemented"), true);

        RootTraceApm.flush();
        RootTraceApm.shutdown();
    }
}
