package io.roottrace.apm;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Periodically drains the buffer and posts one ingest payload per interval. */
final class Flusher {

    private static final Logger log = Logger.getLogger("io.roottrace.apm");

    // Deployment pods look like <name>-<replicaset-hash>-<suffix>; StatefulSet
    // pods look like <name>-<ordinal>. Names matching neither are sent as-is.
    private static final Pattern K8S_DEPLOYMENT_POD =
            Pattern.compile("^(.+)-[a-z0-9]{5,10}-[a-z0-9]{5}$");
    private static final Pattern K8S_STATEFULSET_POD = Pattern.compile("^(.+)-\\d+$");
    private static final String K8S_NAMESPACE_FILE =
            "/var/run/secrets/kubernetes.io/serviceaccount/namespace";

    private final ApmConfig config;
    private final MetricBuffer buffer;
    private final TraceBuffer traceBuffer;
    private final LogBuffer logBuffer;
    private final HttpSender sender;
    private final RuntimeMetrics runtimeMetrics; // null when disabled
    private final String hostname;
    private final String deployment; // nullable
    private final String namespace; // nullable
    private final Map<String, Object> kubernetes; // null outside Kubernetes
    private final ScheduledExecutorService executor;

    // Deadlines set from a 429's Retry-After; guarded by flushOnce's lock.
    // Separate per endpoint: the server rate-limits /apm/ingest and
    // /logs/ingest independently, and a chatty log stream getting throttled
    // must not stop metrics -- the signal you most need when something is
    // going wrong -- from flowing.
    private long nextAllowedSendNanos = System.nanoTime();
    private long nextAllowedLogSendNanos = System.nanoTime();

    // Profiling. Off until the server says otherwise: the SDK polls
    // GET /api/apm/config and starts nothing on its own, so the switch lives
    // in the RootTrace UI where somebody can reach it during the incident it
    // is causing rather than in a redeploy.
    private static final long PROFILE_CONFIG_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(60);
    private Profiler profiler; // null while profiling is off
    private ProfileSettings profileSettings = ProfileSettings.off();
    private long nextProfileConfigNanos = System.nanoTime();
    private long lastProfileUploadNanos = System.nanoTime();

    Flusher(ApmConfig config, MetricBuffer buffer, TraceBuffer traceBuffer, LogBuffer logBuffer,
            HttpSender sender, RuntimeMetrics runtimeMetrics) {
        this.config = config;
        this.buffer = buffer;
        this.traceBuffer = traceBuffer;
        this.logBuffer = logBuffer;
        this.sender = sender;
        this.runtimeMetrics = runtimeMetrics;
        this.hostname = resolveHostname();
        // Kubernetes context, resolved once here. Explicit configuration
        // (builder values, then the ROOTTRACE_APM_DEPLOYMENT /
        // ROOTTRACE_APM_NAMESPACE env vars, both handled by ApmConfig) wins;
        // in-cluster auto-detection only fills the gaps, and only when
        // KUBERNETES_SERVICE_HOST says the process runs inside a cluster.
        String deployment = config.deployment();
        String namespace = config.namespace();
        String host = System.getenv("KUBERNETES_SERVICE_HOST");
        boolean inCluster = host != null && !host.isBlank();
        if (inCluster) {
            if (deployment == null) {
                deployment = deploymentFromPod(hostname);
            }
            if (namespace == null) {
                namespace = readNamespaceFile();
            }
        }
        this.deployment = deployment;
        this.namespace = namespace;
        if (inCluster || deployment != null || namespace != null) {
            Map<String, Object> context = new LinkedHashMap<>();
            context.put("deployment", deployment); // Json skips null fields
            context.put("namespace", namespace);
            context.put("pod", hostname); // always sent with the object
            this.kubernetes = context;
        } else {
            this.kubernetes = null; // the payload omits the object entirely
        }
        this.executor = Executors.newSingleThreadScheduledExecutor(task -> {
            Thread thread = new Thread(task, "roottrace-apm-flusher");
            thread.setDaemon(true);
            return thread;
        });
    }

    /** The resolved Kubernetes deployment name, or null. */
    String deployment() {
        return deployment;
    }

    /** The resolved Kubernetes namespace, or null. */
    String namespace() {
        return namespace;
    }

    void start() {
        long interval = config.intervalSeconds();
        executor.scheduleAtFixedRate(this::scheduledTick, interval, interval, TimeUnit.SECONDS);
    }

    /** Flushes, swallowing every failure so neither the schedule nor the app dies. */
    void flushSafely() {
        flushSafely(false);
    }

    /**
     * One scheduled tick: config, then metrics, then the profile.
     *
     * <p>Deliberately not what the public {@code flush()} calls. A caller
     * asking to flush wants its buffered metrics sent, not a second connection
     * opened to the control plane and not the sampler restarted underneath it.
     */
    private void scheduledTick() {
        // Config first, so a profile just switched on in the UI starts before
        // this tick's upload rather than after it.
        refreshProfileConfig();
        flushSafely(false);
        flushProfile();
        flushSecurityEvents();
    }

    /**
     * Asks the server whether to profile, and starts or stops accordingly.
     *
     * <p>FAILS CLOSED. If the config cannot be fetched — network, auth, a
     * malformed response — profiling does not start, and a running profiler
     * keeps the settings it already has rather than being torn down for a
     * transient blip. An SDK that defaults to <em>on</em> when the control
     * plane is unreachable is the wrong failure direction for code running
     * inside somebody else's process.
     */
    private void refreshProfileConfig() {
        boolean running;
        synchronized (this) {
            if (System.nanoTime() - nextProfileConfigNanos < 0) {
                return;
            }
            nextProfileConfigNanos = System.nanoTime() + PROFILE_CONFIG_INTERVAL_NANOS;
            running = profiler != null;
        }
        // The round trip happens outside the monitor on purpose: the public
        // flush() locks the same object, and a 10-second HTTP timeout holding
        // it would stall the caller's flush for no reason.
        ProfileSettings fetched;
        try {
            fetched = ProfileSettings.clamp(sender.fetchProfileConfig(config.service()));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return;
        } catch (Exception e) {
            if (!running) {
                log.fine("RootTrace profiling stays off: config could not be fetched: " + e);
            }
            return;
        }
        applyProfileConfig(fetched);
    }

    private synchronized void applyProfileConfig(ProfileSettings fetched) {
        if (!fetched.enabled()) {
            if (profiler != null) {
                log.info("RootTrace profiling turned off from the UI");
                profiler.stop();
                profiler = null;
            }
            profileSettings = fetched;
            return;
        }
        if (profiler != null && !fetched.differsFrom(profileSettings)) {
            return;
        }
        if (profiler != null) {
            // A rate change restarts the sampler: a running loop's interval is
            // baked into its schedule, and mutating it underneath would leave
            // already-counted samples weighted by the old period.
            log.info("RootTrace profiling settings changed; restarting the sampler");
            profiler.stop();
            profiler = null;
        }
        profileSettings = fetched;
        lastProfileUploadNanos = System.nanoTime();
        Profiler started = new Profiler(fetched);
        started.start();
        profiler = started;
        log.info("RootTrace profiling on: wall-clock at " + fetched.sampleRateHz() + "Hz");
    }

    /**
     * Uploads the profile for the window that just ended.
     *
     * <p>Profiles are dropped rather than retried. They are large, they are
     * statistical, and a lost window leaves a slightly thinner flame graph —
     * a far better outcome than a retry queue growing inside the application.
     */
    /**
     * Ship whatever {@link SecuritySinks} recorded since the last flush.
     *
     * <p>Dropped rather than retried, like profiles: a retry queue inside a
     * process that may already be compromised is the wrong place to hold
     * evidence. The server keeps what arrives.
     */
    private void flushSecurityEvents() {
        List<Map<String, Object>> events = SecuritySinks.drain();
        if (events.isEmpty()) {
            return;
        }
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("service", config.service());
        payload.put("service_version", config.serviceVersion());
        payload.put("deployment", deployment);
        payload.put("events", events);
        try {
            sender.sendSecurityEvents(Json.write(payload));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            log.fine("RootTrace dropping " + events.size() + " security events: upload to "
                    + sender.securityUrl() + " failed: " + e);
        }
    }

    private synchronized void flushProfile() {
        if (profiler == null) {
            return;
        }
        // One upload per configured interval, not per metric flush: a 30s
        // metric cadence would otherwise cut every profile in half.
        long due = TimeUnit.SECONDS.toNanos(profileSettings.uploadIntervalSeconds());
        if (System.nanoTime() - lastProfileUploadNanos < due) {
            return;
        }
        lastProfileUploadNanos = System.nanoTime();
        Map<String, Object> profile;
        try {
            profile = profiler.drain();
        } catch (RuntimeException e) {
            log.fine("RootTrace profile drain failed: " + e);
            return;
        }
        if (profile == null) {
            return;
        }
        Map<String, Object> payload = new LinkedHashMap<>(profile);
        payload.put("service", config.service());
        payload.put("service_version", config.serviceVersion());
        payload.put("deployment", deployment);
        try {
            sender.sendProfile(Json.write(payload));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            log.fine("RootTrace dropping a profile: upload to " + sender.profilesUrl()
                    + " failed: " + e);
        }
    }

    private void flushSafely(boolean finalFlush) {
        try {
            flushOnce(finalFlush);
        } catch (Exception e) {
            log.log(Level.WARNING, "RootTrace APM flush failed", e);
        }
    }

    void shutdown() {
        executor.shutdown();
        synchronized (this) {
            if (profiler != null) {
                profiler.stop();
                profiler = null;
            }
        }
        flushSafely(true);
    }

    private synchronized void flushOnce(boolean finalFlush) {
        // Logs first and independently: they have their own endpoint, their own
        // rate-limit deadline, and their own failure. A metrics pause must not
        // hold logs hostage, or the reverse.
        flushLogs(finalFlush);
        if (System.nanoTime() - nextAllowedSendNanos < 0) {
            // Rate-limited by a 429; the buffers keep aggregating.
            if (finalFlush) {
                int abandoned = buffer.size() + traceBuffer.size();
                if (abandoned > 0) {
                    log.warning("RootTrace APM shut down during a rate-limit pause, abandoning "
                            + abandoned + " unsent entries");
                }
            }
            return;
        }
        Collection<MetricBuffer.Entry> entries = buffer.drain();
        TraceBuffer.Snapshot traces = traceBuffer.drain();
        if (runtimeMetrics != null) {
            // Into the drained snapshot, past the buffer cap: a full buffer
            // can never starve the runtime metrics.
            entries = runtimeMetrics.collect(entries);
        }
        if (entries.isEmpty() && traces.isEmpty()) {
            return;
        }
        String kept = entries.size() + " metric entries and " + traces.itemCount()
                + " transaction/error/trace items";
        try {
            sender.send(buildPayload(entries, traces));
        } catch (HttpSender.RateLimitedException e) {
            nextAllowedSendNanos = System.nanoTime()
                    + TimeUnit.SECONDS.toNanos(e.retryAfterSeconds);
            log.warning("RootTrace APM ingest rate-limited, keeping " + kept
                    + " and pausing flushes for " + e.retryAfterSeconds + "s: " + e);
            buffer.mergeBack(entries);
            traceBuffer.mergeBack(traces);
        } catch (HttpSender.RejectedException e) {
            // A malformed payload never succeeds; merging it back would loop.
            log.warning("RootTrace APM ingest rejected, dropping " + kept + ": " + e);
        } catch (Exception e) {
            log.warning("RootTrace APM ingest failed, keeping " + kept
                    + " for the next flush: " + e);
            buffer.mergeBack(entries);
            traceBuffer.mergeBack(traces);
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * Drains and ships buffered log records. Same failure rules as the metrics
     * flush: a 429 pauses and keeps, a 4xx drops (resending a payload the
     * server refuses to parse would loop forever), anything else keeps for the
     * next interval.
     */
    private void flushLogs(boolean finalFlush) {
        if (System.nanoTime() - nextAllowedLogSendNanos < 0) {
            if (finalFlush && logBuffer.size() > 0) {
                log.warning("RootTrace APM shut down during a log rate-limit pause, abandoning "
                        + logBuffer.size() + " unsent log records");
            }
            return;
        }
        Collection<Map<String, Object>> records = logBuffer.drain();
        if (records.isEmpty()) {
            return;
        }
        try {
            // "logs" rather than the canonical "entries": the server accepts
            // both, and this matches what Python and Node.js already send.
            sender.sendLogs(Json.write(Map.of("logs", records)));
        } catch (HttpSender.RateLimitedException e) {
            nextAllowedLogSendNanos = System.nanoTime()
                    + TimeUnit.SECONDS.toNanos(e.retryAfterSeconds);
            log.warning("RootTrace log shipping rate-limited, keeping " + records.size()
                    + " records and pausing log flushes for " + e.retryAfterSeconds + "s: " + e);
            logBuffer.mergeBack(records);
        } catch (HttpSender.RejectedException e) {
            log.warning("RootTrace log shipping rejected, dropping " + records.size()
                    + " records: " + e);
        } catch (Exception e) {
            log.warning("RootTrace log shipping failed, keeping " + records.size()
                    + " records for the next flush: " + e);
            logBuffer.mergeBack(records);
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private String buildPayload(Collection<MetricBuffer.Entry> entries,
                                TraceBuffer.Snapshot traces) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("service", config.service());
        payload.put("service_version", config.serviceVersion()); // Json skips null fields
        payload.put("language", "java");
        payload.put("hostname", hostname);
        payload.put("kubernetes", kubernetes); // Json skips null fields
        Map<String, Object> runtime = new LinkedHashMap<>();
        runtime.put("language_version", System.getProperty("java.version"));
        runtime.put("pid", ProcessHandle.current().pid());
        runtime.put("wrapper_version", RootTraceApm.VERSION);
        payload.put("runtime", runtime);
        payload.put("interval_seconds", config.intervalSeconds());

        List<Object> metrics = new ArrayList<>(entries.size());
        for (MetricBuffer.Entry e : entries) {
            Map<String, Object> metric = new LinkedHashMap<>();
            metric.put("name", e.name);
            metric.put("kind", e.kind);
            metric.put("unit", e.unit); // Json skips null fields
            if (!e.tags.isEmpty()) {
                metric.put("tags", e.tags);
            }
            switch (e.kind) {
                case "counter":
                    metric.put("count", e.count);
                    metric.put("sum", e.sum);
                    break;
                case "gauge":
                    metric.put("value", e.value);
                    break;
                case "timer":
                    metric.put("count", e.count);
                    metric.put("sum", e.sum);
                    metric.put("min", e.min);
                    metric.put("max", e.max);
                    metric.put("buckets", e.buckets.toPayload()); // Json skips null fields
                    break;
                default:
                    throw new IllegalStateException("unknown metric kind: " + e.kind);
            }
            metrics.add(metric);
        }
        payload.put("metrics", metrics);

        if (!traces.transactions.isEmpty()) {
            List<Object> transactions = new ArrayList<>(traces.transactions.size());
            for (TraceBuffer.TransactionGroup g : traces.transactions) {
                Map<String, Object> transaction = new LinkedHashMap<>();
                transaction.put("name", g.name);
                transaction.put("type", g.type);
                transaction.put("count", g.count);
                transaction.put("sum", g.sum);
                transaction.put("min", g.min);
                transaction.put("max", g.max);
                transaction.put("success", g.success);
                transaction.put("failed", g.failed);
                transaction.put("buckets", g.buckets.toPayload()); // Json skips null fields
                if (!g.spans.isEmpty()) {
                    List<Object> spans = new ArrayList<>(g.spans.size());
                    for (TraceBuffer.SpanBreakdown row : g.spans.values()) {
                        Map<String, Object> span = new LinkedHashMap<>();
                        span.put("type", row.type);
                        span.put("subtype", row.subtype); // Json skips null fields
                        span.put("count", row.count);
                        span.put("sum", row.sum);
                        spans.add(span);
                    }
                    transaction.put("spans", spans);
                }
                transactions.add(transaction);
            }
            payload.put("transactions", transactions);
        }

        if (!traces.errors.isEmpty()) {
            List<Object> errors = new ArrayList<>(traces.errors.size());
            for (TraceBuffer.ErrorGroup g : traces.errors) {
                Map<String, Object> error = new LinkedHashMap<>();
                error.put("fingerprint", g.fingerprint);
                error.put("type", g.type);
                error.put("message", g.message);
                error.put("culprit", g.culprit);
                error.put("count", g.count);
                error.put("transaction_name", g.transactionName); // Json skips null fields
                if (!g.stack.isEmpty()) {
                    error.put("stack", g.stack);
                }
                errors.add(error);
            }
            payload.put("errors", errors);
        }

        if (!traces.samples.isEmpty()) {
            List<Object> samples = new ArrayList<>(traces.samples.size());
            for (TraceBuffer.Sample s : traces.samples) {
                Map<String, Object> sample = new LinkedHashMap<>();
                sample.put("trace_id", s.traceId);
                sample.put("transaction_name", s.transactionName);
                sample.put("transaction_type", s.transactionType);
                sample.put("duration_ms", s.durationMs);
                sample.put("started_at", s.startedAt);
                sample.put("outcome", s.outcome);
                sample.put("spans_dropped", s.spansDropped);
                if (s.http != null && !s.http.isEmpty()) {
                    sample.put("http", s.http);
                }
                List<Object> spans = new ArrayList<>(s.spans.size());
                for (TraceBuffer.SampleSpan span : s.spans) {
                    Map<String, Object> out = new LinkedHashMap<>();
                    out.put("name", span.name);
                    out.put("type", span.type);
                    out.put("subtype", span.subtype); // Json skips null fields
                    out.put("start_offset_ms", span.startOffsetMs);
                    out.put("duration_ms", span.durationMs);
                    spans.add(out);
                }
                sample.put("spans", spans);
                samples.add(sample);
            }
            payload.put("trace_samples", samples);
        }
        return Json.write(payload);
    }

    /** Collapses a pod name to its workload name; package-private for the harness. */
    static String deploymentFromPod(String pod) {
        Matcher matcher = K8S_DEPLOYMENT_POD.matcher(pod);
        if (matcher.matches()) {
            return matcher.group(1);
        }
        matcher = K8S_STATEFULSET_POD.matcher(pod);
        return matcher.matches() ? matcher.group(1) : pod;
    }

    /** The serviceaccount namespace, or null when unreadable. Never throws. */
    private static String readNamespaceFile() {
        try {
            String namespace = new String(
                    Files.readAllBytes(Paths.get(K8S_NAMESPACE_FILE)),
                    StandardCharsets.UTF_8).trim();
            return namespace.isEmpty() ? null : namespace;
        } catch (Exception e) {
            return null; // not in a pod, or the file is not mounted
        }
    }

    private static String resolveHostname() {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (UnknownHostException e) {
            String env = System.getenv("HOSTNAME");
            if (env == null || env.isBlank()) {
                env = System.getenv("COMPUTERNAME");
            }
            return env != null && !env.isBlank() ? env : "unknown";
        }
    }
}
