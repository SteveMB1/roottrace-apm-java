package io.roottrace.apm;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;

/** Posts ingest payloads to the RootTrace API. */
final class HttpSender {

    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    private final HttpClient client;
    private final URI endpoint;
    private final URI logsEndpoint;
    private final URI profilesEndpoint;
    private final URI securityEndpoint;
    private final String base;
    private final String token;

    HttpSender(String apiUrl, String token) {
        this.client = HttpClient.newBuilder().connectTimeout(TIMEOUT).build();
        String base = apiUrl.endsWith("/") ? apiUrl.substring(0, apiUrl.length() - 1) : apiUrl;
        this.base = base;
        this.endpoint = URI.create(base + "/apm/ingest");
        this.logsEndpoint = URI.create(base + "/logs/ingest");
        this.profilesEndpoint = URI.create(base + "/apm/profiles");
        this.securityEndpoint = URI.create(base + "/apm/security-events");
        // Fail fast in init(): an endpoint the client cannot request (bad
        // scheme, missing host) would otherwise throw on every send.
        HttpRequest.newBuilder(endpoint);
        HttpRequest.newBuilder(logsEndpoint);
        this.token = token;
    }

    /** The full flush target, &lt;apiUrl&gt;/apm/ingest. */
    String ingestUrl() {
        return endpoint.toString();
    }

    /** The log shipping target, &lt;apiUrl&gt;/logs/ingest. */
    String logsUrl() {
        return logsEndpoint.toString();
    }

    /** The profile upload target, &lt;apiUrl&gt;/apm/profiles. */
    String profilesUrl() {
        return profilesEndpoint.toString();
    }

    /** The sink-report target, &lt;apiUrl&gt;/apm/security-events. */
    String securityUrl() {
        return securityEndpoint.toString();
    }

    /** Where the SDK asks what it should be doing about profiling. */
    String configUrl(String service) {
        return base + "/apm/config?service="
                + URLEncoder.encode(service, StandardCharsets.UTF_8);
    }

    /**
     * Reads the profiling config for this service.
     *
     * <p>The organization and environment come from the collector token
     * server-side, never from this request, so the SDK cannot ask for another
     * environment's settings even if it wanted to.
     */
    Map<String, Object> fetchProfileConfig(String service)
            throws IOException, InterruptedException {
        HttpRequest request = HttpRequest.newBuilder(URI.create(configUrl(service)))
                .timeout(TIMEOUT)
                .header("Authorization", "Collector " + token)
                .header("Accept", "application/json")
                .header("User-Agent", "roottrace-apm-java/" + RootTraceApm.VERSION)
                .GET()
                .build();
        HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
        int status = response.statusCode();
        if (status < 200 || status >= 300) {
            throw new IOException("RootTrace /apm/config returned HTTP " + status);
        }
        String body = response.body();
        // Bounded: this is parsed into a config that controls a sampling loop,
        // and an unbounded read from the network is not something to do on the
        // strength of the URL being ours.
        if (body.length() > 256 * 1024) {
            throw new IOException("RootTrace /apm/config response was implausibly large");
        }
        return Json.readObject(body);
    }

    /** Uploads one profile. Same auth and failure contract as the ingest send. */
    void sendProfile(String jsonBody) throws IOException, InterruptedException {
        post(profilesEndpoint, jsonBody);
    }

    /**
     * Sink reports go to their own endpoint for the same reason logs do: a
     * rejected security batch must not take a flush of metrics with it.
     */
    void sendSecurityEvents(String jsonBody) throws IOException, InterruptedException {
        post(securityEndpoint, jsonBody);
    }

    void send(String jsonBody) throws IOException, InterruptedException {
        post(endpoint, jsonBody);
    }

    /**
     * Logs go to their own endpoint, so a rejected log batch cannot take a
     * flush of metrics with it.
     */
    void sendLogs(String jsonBody) throws IOException, InterruptedException {
        post(logsEndpoint, jsonBody);
    }

    private void post(URI target, String jsonBody) throws IOException, InterruptedException {
        HttpRequest request = HttpRequest.newBuilder(target)
                .timeout(TIMEOUT)
                .header("Authorization", "Collector " + token)
                .header("Content-Type", "application/json")
                .header("User-Agent", "roottrace-apm-java/" + RootTraceApm.VERSION)
                .POST(HttpRequest.BodyPublishers.ofString(jsonBody))
                .build();
        HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
        int status = response.statusCode();
        if (status >= 200 && status < 300) {
            return;
        }
        String body = response.body();
        if (body.length() > 500) {
            body = body.substring(0, 500) + "...";
        }
        // Names the path: with two endpoints in play, "ingest failed" alone
        // leaves you guessing which one.
        String message = "RootTrace " + target.getPath() + " returned HTTP " + status + ": " + body;
        if (status == 429) {
            throw new RateLimitedException(message, retryAfterSeconds(response));
        }
        if (status >= 400 && status < 500) {
            throw new RejectedException(message);
        }
        throw new IOException(message);
    }

    /** Retry-After in its integer-seconds form; 0 when absent or not an integer. */
    private static long retryAfterSeconds(HttpResponse<?> response) {
        String raw = response.headers().firstValue("Retry-After").orElse("");
        try {
            return Math.max(0, Long.parseLong(raw.trim()));
        } catch (NumberFormatException e) {
            return 0; // absent or the HTTP-date form; retry on the next interval
        }
    }

    /** HTTP 429: the server wants us to wait {@link #retryAfterSeconds} before resending. */
    static final class RateLimitedException extends IOException {
        private static final long serialVersionUID = 1L;

        final long retryAfterSeconds;

        RateLimitedException(String message, long retryAfterSeconds) {
            super(message);
            this.retryAfterSeconds = retryAfterSeconds;
        }
    }

    /** Any other 4xx: the payload was rejected and resending it can never succeed. */
    static final class RejectedException extends IOException {
        private static final long serialVersionUID = 1L;

        RejectedException(String message) {
            super(message);
        }
    }
}
