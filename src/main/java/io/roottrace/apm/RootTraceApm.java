package io.roottrace.apm;

import java.net.http.HttpClient;
import java.time.Instant;
import java.util.Collection;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Static entry point for RootTrace APM. Call {@link #init(ApmConfig)} once at
 * startup; instruments created before init are safe no-ops that log a single
 * warning. Recording never throws into the host application.
 */
public final class RootTraceApm {

    static final String VERSION = "0.4.1";

    private static final Logger log = Logger.getLogger("io.roottrace.apm");
    private static final RootTraceApm INSTANCE = new RootTraceApm();
    private static final AtomicBoolean notInitializedWarned = new AtomicBoolean();
    private static final AtomicBoolean nullExceptionWarned = new AtomicBoolean();
    private static volatile State state;

    private RootTraceApm() {
    }

    /** Starts the background flusher. Calling twice keeps the first configuration. */
    public static synchronized RootTraceApm init(ApmConfig config) {
        if (state != null) {
            log.warning("RootTraceApm.init called more than once; keeping the existing configuration");
            return INSTANCE;
        }
        MetricBuffer buffer = new MetricBuffer();
        TraceBuffer traceBuffer = new TraceBuffer();
        LogBuffer logBuffer = new LogBuffer();
        HttpSender sender = new HttpSender(config.apiUrl(), config.token());
        RuntimeMetrics runtimeMetrics = config.runtimeMetrics() ? new RuntimeMetrics() : null;
        Flusher flusher = new Flusher(config, buffer, traceBuffer, logBuffer, sender, runtimeMetrics);
        flusher.start();
        state = new State(buffer, traceBuffer, logBuffer, flusher, config.service(), config.apiUrl(),
                sender.ingestUrl(), sender.logsUrl(), flusher.deployment(), flusher.namespace());
        Runtime.getRuntime()
                .addShutdownHook(new Thread(RootTraceApm::shutdown, "roottrace-apm-shutdown"));
        return INSTANCE;
    }

    /** The resolved RootTrace API base URL for diagnostics, or null before init. */
    public static String apiUrl() {
        State s = state;
        return s == null ? null : s.apiUrl;
    }

    /** The full flush target, apiUrl() + "/apm/ingest", or null before init. */
    public static String ingestUrl() {
        State s = state;
        return s == null ? null : s.ingestUrl;
    }

    /** The log shipping target, apiUrl() + "/logs/ingest", or null before init. */
    public static String logsUrl() {
        State s = state;
        return s == null ? null : s.logsUrl;
    }

    /** The resolved Kubernetes deployment name, or null (also before init). */
    public static String deployment() {
        State s = state;
        return s == null ? null : s.deployment;
    }

    /** The resolved Kubernetes namespace, or null (also before init). */
    public static String namespace() {
        State s = state;
        return s == null ? null : s.namespace;
    }

    public static Counter counter(String name) {
        return counter(name, null, null);
    }

    public static Counter counter(String name, Map<String, String> tags, String unit) {
        return new Counter(name, tags, unit);
    }

    public static Gauge gauge(String name) {
        return gauge(name, null, null);
    }

    public static Gauge gauge(String name, Map<String, String> tags, String unit) {
        return new Gauge(name, tags, unit);
    }

    public static Timer timer(String name) {
        return timer(name, null, null);
    }

    public static Timer timer(String name, Map<String, String> tags, String unit) {
        return new Timer(name, tags, unit == null ? "ms" : unit);
    }

    public static Transaction startTransaction(String name) {
        return startTransaction(name, "custom", null);
    }

    public static Transaction startTransaction(String name, String type) {
        return startTransaction(name, type, null);
    }

    /**
     * Starts a transaction and makes it the current thread's active one. A
     * valid W3C traceparent (from an incoming request) makes the transaction
     * join that trace; pass null to start a new one.
     */
    public static Transaction startTransaction(String name, String type,
                                               String traceparentOrNull) {
        return new Transaction(name, type, traceparentOrNull);
    }

    /**
     * Captures an exception outside a transaction body. When handled is false
     * and a transaction is active on this thread, it is also marked failed.
     */
    public static void captureException(Throwable exception, boolean handled) {
        try {
            if (exception == null) {
                warnNullException();
                return;
            }
            Transaction active = Transaction.current();
            if (active != null && !handled) {
                active.markFailed();
            }
            recordError(exception, active == null ? null : active.name());
        } catch (RuntimeException e) {
            log.log(Level.WARNING, "RootTrace APM failed to capture an exception", e);
        }
    }

    /**
     * Wraps a {@link java.net.http.HttpClient} so every request records the
     * http.client metrics and, inside a transaction, an http span plus a
     * traceparent header. Wrapping an already-wrapped client returns it as is.
     * A null client is a misconfiguration and fails fast with a
     * {@link NullPointerException} (the carve-out documented in PROTOCOL.md).
     */
    public static HttpClient wrap(HttpClient client) {
        Objects.requireNonNull(client, "RootTraceApm.wrap requires a non-null HttpClient");
        if (client instanceof InstrumentedHttpClient) {
            return client;
        }
        return new InstrumentedHttpClient(client);
    }

    /**
     * Ships one log record to RootTrace, correlated to the current
     * transaction's trace when there is one.
     *
     * <p>Records buffer in memory (cap 500, drop-oldest) and go out on the
     * existing flush cadence, to {@code <apiUrl>/logs/ingest}. The level is
     * free-form and normalized server-side (debug/info/warn/error/fatal, with
     * warning and critical aliased); an unknown level is rejected by the
     * server rather than guessed at here.
     *
     * <p>Never throws into the host application. Prefer the Logback appender
     * for existing logging; this is the direct path for apps without one.
     *
     * @param level   debug, info, warn, error or fatal
     * @param message the log message; truncated at 8KB
     */
    public static void log(String level, String message) {
        log(level, message, null, null);
    }

    /** As {@link #log(String, String)}, with structured attributes. */
    public static void log(String level, String message, Map<String, ?> attrs) {
        log(level, message, attrs, null);
    }

    /**
     * As {@link #log(String, String)}, with structured attributes and an
     * explicit logger/category name.
     *
     * <p>Attribute keys that look like secrets (password, token, api_key,
     * authorization, cookie, session and friends) have their values replaced
     * with {@code [REDACTED]} before the record leaves the process.
     */
    public static void log(String level, String message, Map<String, ?> attrs, String logger) {
        recordLogEvent(level, message, logger, null, attrs);
    }

    /**
     * The one path every log record takes, whether from {@link #log} or an
     * appender. Never throws.
     */
    static void recordLogEvent(String level, String message, String logger, Instant timestamp,
                               Map<String, ?> attrs) {
        State s = state;
        if (s == null) {
            warnNotInitialized();
            return;
        }
        try {
            if (message == null) {
                return;
            }
            s.logBuffer.record(LogRecordBuilder.build(s.service, level, message, logger, timestamp,
                    attrs, LogRecordBuilder.currentTraceId()));
        } catch (RuntimeException e) {
            log.log(Level.WARNING, "RootTrace APM failed to record a log record", e);
        }
    }

    /** Sends everything aggregated so far without waiting for the interval. */
    public static void flush() {
        State s = state;
        if (s == null) {
            warnNotInitialized();
            return;
        }
        s.flusher.flushSafely();
    }

    /** Stops the flusher after a final flush. Also runs from a JVM shutdown hook. */
    public static void shutdown() {
        State s;
        synchronized (RootTraceApm.class) {
            s = state;
            state = null;
        }
        if (s != null) {
            s.flusher.shutdown();
        }
    }

    static void recordCounter(String name, Map<String, String> tags, String tagsKey, String unit,
                              double amount) {
        MetricBuffer buffer = liveBuffer();
        if (buffer == null) {
            return;
        }
        try {
            buffer.recordCounter(name, tags, tagsKey, unit, amount);
        } catch (RuntimeException e) {
            log.log(Level.WARNING, "RootTrace APM failed to record " + name, e);
        }
    }

    static void recordGauge(String name, Map<String, String> tags, String tagsKey, String unit,
                            double value) {
        MetricBuffer buffer = liveBuffer();
        if (buffer == null) {
            return;
        }
        try {
            buffer.recordGauge(name, tags, tagsKey, unit, value);
        } catch (RuntimeException e) {
            log.log(Level.WARNING, "RootTrace APM failed to record " + name, e);
        }
    }

    static void recordTimer(String name, Map<String, String> tags, String tagsKey, String unit,
                            double ms) {
        MetricBuffer buffer = liveBuffer();
        if (buffer == null) {
            return;
        }
        try {
            buffer.recordTimer(name, tags, tagsKey, unit, ms);
        } catch (RuntimeException e) {
            log.log(Level.WARNING, "RootTrace APM failed to record " + name, e);
        }
    }

    /** Folds a completed transaction into the trace buffer; called from Transaction. */
    static void recordTransaction(String name, String type, double durationMs, boolean failed,
                                  Collection<TraceBuffer.SpanBreakdown> breakdown,
                                  TraceBuffer.Sample sample) {
        TraceBuffer buffer = liveTraceBuffer();
        if (buffer == null) {
            return;
        }
        try {
            buffer.recordTransaction(name, type, durationMs, failed, breakdown, sample);
        } catch (RuntimeException e) {
            log.log(Level.WARNING, "RootTrace APM failed to record transaction " + name, e);
        }
    }

    static void recordError(Throwable exception, String transactionName) {
        TraceBuffer buffer = liveTraceBuffer();
        if (buffer == null) {
            return;
        }
        try {
            buffer.captureError(exception, transactionName);
        } catch (RuntimeException e) {
            log.log(Level.WARNING, "RootTrace APM failed to capture an exception", e);
        }
    }

    static void warnNullException() {
        if (nullExceptionWarned.compareAndSet(false, true)) {
            log.warning("RootTrace APM ignored a null exception");
        }
    }

    private static MetricBuffer liveBuffer() {
        State s = state;
        if (s == null) {
            warnNotInitialized();
            return null;
        }
        return s.buffer;
    }

    private static TraceBuffer liveTraceBuffer() {
        State s = state;
        if (s == null) {
            warnNotInitialized();
            return null;
        }
        return s.traceBuffer;
    }

    private static void warnNotInitialized() {
        if (notInitializedWarned.compareAndSet(false, true)) {
            log.warning("RootTrace APM is not initialized; metric recordings are dropped"
                    + " until RootTraceApm.init(...) is called");
        }
    }

    private static final class State {
        final MetricBuffer buffer;
        final TraceBuffer traceBuffer;
        final LogBuffer logBuffer;
        final Flusher flusher;
        final String service;
        final String apiUrl;
        final String ingestUrl;
        final String logsUrl;
        final String deployment; // nullable
        final String namespace; // nullable

        State(MetricBuffer buffer, TraceBuffer traceBuffer, LogBuffer logBuffer, Flusher flusher,
              String service, String apiUrl, String ingestUrl, String logsUrl, String deployment,
              String namespace) {
            this.buffer = buffer;
            this.traceBuffer = traceBuffer;
            this.logBuffer = logBuffer;
            this.flusher = flusher;
            this.service = service;
            this.apiUrl = apiUrl;
            this.ingestUrl = ingestUrl;
            this.logsUrl = logsUrl;
            this.deployment = deployment;
            this.namespace = namespace;
        }
    }
}
