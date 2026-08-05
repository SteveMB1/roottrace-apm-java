package io.roottrace.apm;

import java.io.IOException;
import java.net.Authenticator;
import java.net.CookieHandler;
import java.net.ProxySelector;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.WebSocket;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Logger;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;

/**
 * Delegating {@link HttpClient} from {@link RootTraceApm#wrap}. Every request
 * records the http.client.duration timer and http.client.requests counter,
 * tagged with the destination host:port and the status class; inside a
 * transaction it also becomes an http span and carries a W3C traceparent
 * header. Instrumentation failures fall back to the raw delegate call — the
 * wrapper never throws beyond what the delegate itself throws, and the
 * delegate is called exactly once per request.
 */
final class InstrumentedHttpClient extends HttpClient {

    private static final Logger log = Logger.getLogger("io.roottrace.apm");
    private static final AtomicBoolean instrumentationWarned = new AtomicBoolean();

    private final HttpClient delegate;

    InstrumentedHttpClient(HttpClient delegate) {
        this.delegate = delegate;
    }

    @Override
    public <T> HttpResponse<T> send(HttpRequest request, HttpResponse.BodyHandler<T> handler)
            throws IOException, InterruptedException {
        Call call = Call.begin(request);
        long startNanos = System.nanoTime();
        try {
            HttpResponse<T> response = delegate.send(call.request, handler);
            call.finish(startNanos, statusTag(response.statusCode()));
            return response;
        } catch (Throwable e) {
            call.finish(startNanos, "error");
            throw e;
        }
    }

    @Override
    public <T> CompletableFuture<HttpResponse<T>> sendAsync(HttpRequest request,
            HttpResponse.BodyHandler<T> handler) {
        Call call = Call.begin(request);
        long startNanos = System.nanoTime();
        CompletableFuture<HttpResponse<T>> future;
        try {
            future = delegate.sendAsync(call.request, handler);
        } catch (Throwable e) {
            call.finish(startNanos, "error");
            throw e;
        }
        return call.finishOnComplete(future, startNanos);
    }

    @Override
    public <T> CompletableFuture<HttpResponse<T>> sendAsync(HttpRequest request,
            HttpResponse.BodyHandler<T> handler, HttpResponse.PushPromiseHandler<T> pushHandler) {
        Call call = Call.begin(request);
        long startNanos = System.nanoTime();
        CompletableFuture<HttpResponse<T>> future;
        try {
            future = delegate.sendAsync(call.request, handler, pushHandler);
        } catch (Throwable e) {
            call.finish(startNanos, "error");
            throw e;
        }
        return call.finishOnComplete(future, startNanos);
    }

    @Override
    public Optional<CookieHandler> cookieHandler() {
        return delegate.cookieHandler();
    }

    @Override
    public Optional<Duration> connectTimeout() {
        return delegate.connectTimeout();
    }

    @Override
    public Redirect followRedirects() {
        return delegate.followRedirects();
    }

    @Override
    public Optional<ProxySelector> proxy() {
        return delegate.proxy();
    }

    @Override
    public SSLContext sslContext() {
        return delegate.sslContext();
    }

    @Override
    public SSLParameters sslParameters() {
        return delegate.sslParameters();
    }

    @Override
    public Optional<Authenticator> authenticator() {
        return delegate.authenticator();
    }

    @Override
    public Version version() {
        return delegate.version();
    }

    @Override
    public Optional<Executor> executor() {
        return delegate.executor();
    }

    @Override
    public WebSocket.Builder newWebSocketBuilder() {
        return delegate.newWebSocketBuilder();
    }

    /** "2xx" for 200-299 and so on; the delegate never returns codes under 100. */
    private static String statusTag(int status) {
        return (status / 100) + "xx";
    }

    /**
     * Per-request instrumentation, prepared before the delegate call and
     * recorded after it. Both halves swallow their own failures.
     */
    private static final class Call {
        final HttpRequest request; // what to actually send
        final String destination;  // null when instrumentation failed
        final Span span;           // null outside a transaction

        private Call(HttpRequest request, String destination, Span span) {
            this.request = request;
            this.destination = destination;
            this.span = span;
        }

        static Call begin(HttpRequest request) {
            try {
                String destination = destination(request.uri());
                Transaction transaction = Transaction.current();
                if (transaction == null) {
                    return new Call(request, destination, null);
                }
                Span span = transaction.startSpan(request.method() + " " + destination, "http",
                        destination);
                return new Call(withTraceparent(request, transaction.traceId()), destination,
                        span);
            } catch (RuntimeException e) {
                warnInstrumentationFailure(e);
                return new Call(request, null, null);
            }
        }

        void finish(long startNanos, String status) {
            try {
                double ms = (System.nanoTime() - startNanos) / 1_000_000.0;
                if (span != null) {
                    span.close();
                }
                if (destination == null) {
                    return;
                }
                Map<String, String> tags = new TreeMap<>();
                tags.put("destination", destination);
                tags.put("status", status);
                String tagsKey = MetricBuffer.tagsKey(tags);
                RootTraceApm.recordTimer("http.client.duration", tags, tagsKey, "ms", ms);
                RootTraceApm.recordCounter("http.client.requests", tags, tagsKey, null, 1.0);
            } catch (RuntimeException e) {
                warnInstrumentationFailure(e);
            }
        }

        /**
         * Records the call when the delegate's future completes. Returns a
         * future whose cancel() forwards to the delegate's — the plain
         * whenComplete result would sever cancellation.
         */
        <T> CompletableFuture<HttpResponse<T>> finishOnComplete(
                CompletableFuture<HttpResponse<T>> future, long startNanos) {
            try {
                CompletableFuture<HttpResponse<T>> result = new CompletableFuture<>() {
                    @Override
                    public boolean cancel(boolean mayInterruptIfRunning) {
                        boolean cancelled = super.cancel(mayInterruptIfRunning);
                        future.cancel(mayInterruptIfRunning);
                        return cancelled;
                    }
                };
                future.whenComplete((response, error) -> {
                    finish(startNanos,
                            response != null ? statusTag(response.statusCode()) : "error");
                    if (error != null) {
                        result.completeExceptionally(error);
                    } else {
                        result.complete(response);
                    }
                });
                return result;
            } catch (RuntimeException e) {
                warnInstrumentationFailure(e);
                return future;
            }
        }

        /** host:port, defaulting the port from the scheme when the URI has none. */
        private static String destination(URI uri) {
            String host = uri.getHost();
            if (host == null) {
                // The delegate rejects such requests too; instrumentation skips them.
                throw new IllegalArgumentException("request URI has no host: " + uri);
            }
            int port = uri.getPort();
            if (port == -1) {
                port = "https".equalsIgnoreCase(uri.getScheme()) ? 443 : 80;
            }
            return host + ":" + port;
        }

        /**
         * Copies the request with a traceparent header. Java 11 has no
         * HttpRequest.newBuilder(HttpRequest), so every attribute is copied
         * by hand.
         */
        private static HttpRequest withTraceparent(HttpRequest request, String traceId) {
            HttpRequest.Builder builder = HttpRequest.newBuilder()
                    .uri(request.uri())
                    .expectContinue(request.expectContinue());
            Optional<HttpRequest.BodyPublisher> body = request.bodyPublisher();
            if (body.isPresent()) {
                builder.method(request.method(), body.get());
            } else if ("GET".equals(request.method())) {
                // Attaching noBody() to a bodyless request would grow a
                // Content-Length: 0 header, changing e.g. plain GET semantics.
                builder.GET();
            } else if ("DELETE".equals(request.method())) {
                builder.DELETE();
            } else {
                builder.method(request.method(), HttpRequest.BodyPublishers.noBody());
            }
            request.timeout().ifPresent(builder::timeout);
            request.version().ifPresent(builder::version);
            request.headers().map()
                    .forEach((name, values) -> values.forEach(v -> builder.header(name, v)));
            builder.setHeader("traceparent",
                    "00-" + traceId + "-" + Transaction.randomHex(16) + "-01");
            return builder.build();
        }

        private static void warnInstrumentationFailure(RuntimeException e) {
            if (instrumentationWarned.compareAndSet(false, true)) {
                log.warning("RootTrace APM HTTP client instrumentation failed; requests are"
                        + " sent uninstrumented when this happens: " + e);
            }
        }
    }
}
