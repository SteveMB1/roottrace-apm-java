package io.roottrace.apm;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Logger;

/**
 * One unit of work — a request being served, a job run. Created by
 * {@link RootTraceApm#startTransaction}; closing it folds the transaction into
 * the per-(name, type) aggregates and offers it as a trace sample. A
 * ThreadLocal tracks the transaction active on each thread, so spans and
 * outbound HTTP calls attach to it. Transactions are thread-bound: only the
 * thread that started one sees it as active. Closing from any thread is safe;
 * every other thread simply treats a closed transaction as absent. Like the
 * metric instruments, nothing here throws into the host application.
 */
public final class Transaction implements AutoCloseable {

    static final int MAX_NAME_LENGTH = 200;
    static final int MAX_TYPE_LENGTH = 40;
    static final int MAX_SAMPLE_SPANS = 100;
    static final int MAX_HTTP_PATH_LENGTH = 1024; // http context on trace samples (PROTOCOL.md)
    static final int MAX_HTTP_USER_AGENT_LENGTH = 300;
    static final int MAX_HTTP_IP_LENGTH = 64; // fits IPv6 with a zone id

    private static final Logger log = Logger.getLogger("io.roottrace.apm");
    private static final ThreadLocal<Transaction> ACTIVE = new ThreadLocal<>();
    private static final AtomicBoolean nullNameWarned = new AtomicBoolean();
    private static final AtomicBoolean nameLengthWarned = new AtomicBoolean();
    private static final AtomicBoolean typeLengthWarned = new AtomicBoolean();
    private static final AtomicBoolean invalidTraceparentWarned = new AtomicBoolean();
    private static final AtomicBoolean lateSpanWarned = new AtomicBoolean();
    private static final AtomicBoolean lateHttpWarned = new AtomicBoolean();
    private static final AtomicBoolean invalidStatusWarned = new AtomicBoolean();

    private final String name;
    private final String type;
    private final String traceId;
    private final String startedAt = Instant.now().toString();
    private final long startNanos = System.nanoTime();
    private final Transaction previous; // restored as ACTIVE when this one closes

    private final Object lock = new Object();
    private final LinkedHashMap<Map.Entry<String, String>, TraceBuffer.SpanBreakdown> breakdown =
            new LinkedHashMap<>();
    private final List<TraceBuffer.SampleSpan> sampleSpans = new ArrayList<>();
    private final LinkedHashMap<String, Object> http = new LinkedHashMap<>();
    private int spansDropped;
    private boolean failed;
    // Volatile: read from other threads by current() and the close() chain walk.
    private volatile boolean closed;

    Transaction(String name, String type, String traceparent) {
        if (name == null || name.isBlank()) {
            warnOnce(nullNameWarned,
                    "RootTrace APM transactions need a name; using \"unknown\"");
            name = "unknown";
        } else if (name.length() > MAX_NAME_LENGTH) {
            warnOnce(nameLengthWarned, "RootTrace APM transaction names are limited to "
                    + MAX_NAME_LENGTH + " chars; longer names are truncated");
            name = name.substring(0, MAX_NAME_LENGTH);
        }
        this.name = name;
        if (type == null || type.isBlank()) {
            type = "custom";
        } else if (type.length() > MAX_TYPE_LENGTH) {
            warnOnce(typeLengthWarned, "RootTrace APM transaction types are limited to "
                    + MAX_TYPE_LENGTH + " chars; longer types are truncated");
            type = type.substring(0, MAX_TYPE_LENGTH);
        }
        this.type = type;
        String traceId = parseTraceId(traceparent);
        if (traceId == null && traceparent != null) {
            warnOnce(invalidTraceparentWarned, "RootTrace APM ignored an invalid traceparent"
                    + " header and started a new trace");
        }
        this.traceId = traceId != null ? traceId : randomHex(32);
        this.previous = current(); // never chain to a stale closed transaction
        ACTIVE.set(this);
    }

    /** Starts a timed span attached to this transaction; close it to record. */
    public Span startSpan(String name, String type, String subtype) {
        return new Span(this, name, type, subtype);
    }

    /** "failed" marks the transaction failed; anything else marks it a success. */
    public void setOutcome(String outcome) {
        synchronized (lock) {
            failed = "failed".equals(outcome);
        }
    }

    /**
     * Attaches request details to this transaction; when it wins a
     * trace-sample slot they ship on the sample, so the dashboard can show
     * where a slow or failing request came from. Pass the origin IP as
     * {@code clientIp} (the first X-Forwarded-For hop when behind a proxy)
     * and the direct socket peer as {@code remoteIp}; {@code path} is the
     * real path, query string included. Null fields stay unset; values are
     * clipped to the protocol's limits. Callable more than once — later
     * non-null values win — but has no effect after the transaction closes.
     */
    public void setHttp(String method, String path, Integer statusCode,
                        String clientIp, String remoteIp, String userAgent) {
        synchronized (lock) {
            if (closed) {
                warnOnce(lateHttpWarned,
                        "RootTrace APM ignored http context set after its transaction closed");
                return;
            }
            putIfSet("method", TraceBuffer.clip(method, MAX_TYPE_LENGTH));
            putIfSet("path", TraceBuffer.clip(path, MAX_HTTP_PATH_LENGTH));
            // The server rejects codes outside 0-999 — and a rejected
            // payload takes the whole flush down with it.
            if (statusCode != null && (statusCode < 0 || statusCode > 999)) {
                warnOnce(invalidStatusWarned, "RootTrace APM ignored an http status code"
                        + " outside 0-999");
            } else {
                putIfSet("status_code", statusCode);
            }
            putIfSet("client_ip", TraceBuffer.clip(clientIp, MAX_HTTP_IP_LENGTH));
            putIfSet("remote_ip", TraceBuffer.clip(remoteIp, MAX_HTTP_IP_LENGTH));
            putIfSet("user_agent", TraceBuffer.clip(userAgent, MAX_HTTP_USER_AGENT_LENGTH));
        }
    }

    private void putIfSet(String key, Object value) {
        if (value != null) {
            http.put(key, value);
        }
    }

    /** Marks the transaction failed and captures the error against its name. */
    public void captureException(Throwable exception) {
        if (exception == null) {
            RootTraceApm.warnNullException();
            return;
        }
        markFailed();
        RootTraceApm.recordError(exception, name);
    }

    /** Records the transaction; outcome is success unless it was marked failed. */
    @Override
    public void close() {
        synchronized (lock) {
            if (!closed) {
                closed = true;
                double durationMs = (System.nanoTime() - startNanos) / 1_000_000.0;
                RootTraceApm.recordTransaction(name, type, durationMs, failed, breakdown.values(),
                        new TraceBuffer.Sample(traceId, name, type, durationMs, startedAt,
                                failed ? "failed" : "success", spansDropped, sampleSpans,
                                http.isEmpty() ? null : new LinkedHashMap<>(http)));
            }
        }
        if (ACTIVE.get() == this) {
            // Restore the nearest ancestor still open: with out-of-order
            // closes, an already-closed ancestor must not become active again.
            Transaction ancestor = previous;
            while (ancestor != null && ancestor.closed) {
                ancestor = ancestor.previous;
            }
            if (ancestor != null) {
                ACTIVE.set(ancestor);
            } else {
                ACTIVE.remove();
            }
        }
    }

    /** The transaction active on the current thread, or null. */
    static Transaction current() {
        Transaction active = ACTIVE.get();
        if (active != null && active.closed) {
            // Closed from another thread; clear the stale slot so the
            // transaction is not pinned to this thread forever.
            ACTIVE.remove();
            return null;
        }
        return active;
    }

    void markFailed() {
        synchronized (lock) {
            failed = true;
        }
    }

    String name() {
        return name;
    }

    String traceId() {
        return traceId;
    }

    /**
     * The request context set by {@code setHttp}, or an empty map.
     *
     * <p>Copied rather than handed out: a caller holding the live map could
     * mutate a transaction's context from another thread.
     */
    Map<String, Object> httpContext() {
        synchronized (lock) {
            return new LinkedHashMap<>(http);
        }
    }

    double offsetMs(long nanos) {
        return (nanos - startNanos) / 1_000_000.0;
    }

    /** Called from {@link Span#close()}, possibly on another thread. */
    void addSpan(String name, String type, String subtype, double startOffsetMs,
                 double durationMs) {
        synchronized (lock) {
            if (closed) {
                warnOnce(lateSpanWarned,
                        "RootTrace APM dropped a span closed after its transaction");
                return;
            }
            Map.Entry<String, String> key = TraceBuffer.breakdownKey(type, subtype);
            TraceBuffer.SpanBreakdown row = breakdown.get(key);
            if (row == null && breakdown.size() < TraceBuffer.MAX_BREAKDOWN_ROWS) {
                row = new TraceBuffer.SpanBreakdown(type, subtype);
                breakdown.put(key, row);
            }
            if (row != null) {
                // Rows past the cap are dropped when folding into the group,
                // with the buffer's warning; skipping them here matches that.
                row.count++;
                row.sum += durationMs;
            }
            if (sampleSpans.size() < MAX_SAMPLE_SPANS) {
                sampleSpans.add(new TraceBuffer.SampleSpan(name, type, subtype, startOffsetMs,
                        durationMs));
            } else {
                spansDropped++;
            }
        }
    }

    /**
     * The trace id of a valid W3C traceparent (00-&lt;32 hex&gt;-&lt;16 hex&gt;-&lt;2 hex&gt;,
     * lowercase, trace id not all zeros), or null.
     */
    static String parseTraceId(String traceparent) {
        if (traceparent == null || traceparent.length() != 55
                || !traceparent.startsWith("00-")
                || traceparent.charAt(35) != '-' || traceparent.charAt(52) != '-'
                || !isHex(traceparent, 3, 35) || !isHex(traceparent, 36, 52)
                || !isHex(traceparent, 53, 55)) {
            return null;
        }
        String traceId = traceparent.substring(3, 35);
        return isAllZero(traceId) ? null : traceId;
    }

    /**
     * Random lowercase hex, never all zeros (forbidden by W3C trace context).
     * ThreadLocalRandom is fine here: trace ids are not security material.
     */
    static String randomHex(int chars) {
        StringBuilder sb = new StringBuilder(chars + 15);
        do {
            sb.setLength(0);
            while (sb.length() < chars) {
                sb.append(String.format("%016x", ThreadLocalRandom.current().nextLong()));
            }
            sb.setLength(chars);
        } while (isAllZero(sb));
        return sb.toString();
    }

    private static boolean isHex(String s, int from, int to) {
        for (int i = from; i < to; i++) {
            char c = s.charAt(i);
            if ((c < '0' || c > '9') && (c < 'a' || c > 'f')) {
                return false;
            }
        }
        return true;
    }

    private static boolean isAllZero(CharSequence s) {
        for (int i = 0; i < s.length(); i++) {
            if (s.charAt(i) != '0') {
                return false;
            }
        }
        return true;
    }

    private static void warnOnce(AtomicBoolean warned, String message) {
        if (warned.compareAndSet(false, true)) {
            log.warning(message);
        }
    }
}
