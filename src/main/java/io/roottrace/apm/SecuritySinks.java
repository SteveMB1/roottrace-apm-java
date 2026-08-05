package io.roottrace.apm;

import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Reports that instrumented code reached a call site an attacker needs.
 *
 * <h2>Why this one is explicit when Python's and Node's are not</h2>
 *
 * Those runtimes let a library replace {@code subprocess.Popen} or
 * {@code child_process.spawn} on the module object, so their SDKs detect a
 * spawned process with no application change. Java has no equivalent that a
 * plain library can reach: intercepting {@link ProcessBuilder} means a
 * {@code -javaagent} and bytecode instrumentation at class load, and this
 * artifact's first promise is that it is a dependency, not an agent.
 *
 * <p>So the call is yours to make, at the call sites you already know are
 * risky. That is a worse ergonomic and an honest one — an agent that rewrites
 * ProcessBuilder in every application on the JVM is not a trade this SDK makes
 * on a user's behalf. {@link #wrap(ProcessBuilder)} covers the common case in
 * one call.
 *
 * <h2>The fact, never the payload</h2>
 *
 * Record the executable, the format, the class being deserialized. Never the
 * arguments, the bytes, or the request body: an attacker's argv <em>is</em> the
 * exfiltration, and a monitoring tool that captures it has moved the breach
 * rather than reported it.
 */
public final class SecuritySinks {

    /** Kinds the server accepts from an SDK. Anything else is rejected there. */
    public static final String PROCESS_SPAWN = "process_spawn";
    public static final String DESERIALIZATION = "deserialization";
    public static final String DYNAMIC_EVAL = "dynamic_eval";
    public static final String FILE_ACCESS = "file_access";
    public static final String OUTBOUND_NEW_HOST = "outbound_new_host";

    /**
     * Buffered between flushes, then dropped. A process being driven by an
     * attacker produces these faster than any flush interval, and an unbounded
     * queue inside the victim is its own denial of service.
     */
    static final int MAX_EVENTS = 100;

    static final int MAX_TARGET_LENGTH = 512;

    private static final Deque<Map<String, Object>> EVENTS = new ArrayDeque<>();

    private SecuritySinks() {
    }

    /**
     * Record that a dangerous call site was reached.
     *
     * <p>Never throws. This runs inside a request handler, and instrumentation
     * that breaks the application it watches is worse than no instrumentation.
     *
     * @param kind one of the constants on this class
     * @param target what was reached — an executable path, a format name
     */
    public static void report(String kind, String target) {
        try {
            Transaction tx = Transaction.current();
            Map<String, Object> event = new LinkedHashMap<>();
            event.put("kind", kind);
            event.put("target", clip(target));
            event.put("observed_at", Instant.now().toString());
            // The transaction is what makes the report worth anything: without
            // it there is a fact with no actor. With it the server can name the
            // request, the endpoint, and the address that reached the sink.
            event.put("trace_id", tx == null ? null : tx.traceId());
            event.put("transaction", tx == null ? null : tx.name());
            Map<String, Object> http = tx == null ? null : tx.httpContext();
            event.put("method", http == null ? null : http.get("method"));
            event.put("path", http == null ? null : http.get("path"));
            synchronized (EVENTS) {
                if (EVENTS.size() < MAX_EVENTS) {
                    EVENTS.add(event);
                }
            }
        } catch (RuntimeException e) {
            // Deliberately swallowed; see the class comment.
        }
    }

    /**
     * Report the spawn this builder is about to perform, then hand it back.
     *
     * <pre>{@code
     * Process p = SecuritySinks.wrap(new ProcessBuilder("/usr/bin/convert", input)).start();
     * }</pre>
     *
     * Only the executable is recorded; the rest of the command is the payload.
     */
    public static ProcessBuilder wrap(ProcessBuilder builder) {
        try {
            List<String> command = builder.command();
            report(PROCESS_SPAWN, command.isEmpty() ? "?" : command.get(0));
        } catch (RuntimeException e) {
            // Reporting must not change what the caller was about to do.
        }
        return builder;
    }

    /** Drain what has been recorded since the last flush. */
    static List<Map<String, Object>> drain() {
        synchronized (EVENTS) {
            if (EVENTS.isEmpty()) {
                return List.of();
            }
            List<Map<String, Object>> drained = new ArrayList<>(EVENTS);
            EVENTS.clear();
            return drained;
        }
    }

    static int buffered() {
        synchronized (EVENTS) {
            return EVENTS.size();
        }
    }

    private static String clip(String value) {
        if (value == null) {
            return "";
        }
        return value.length() > MAX_TARGET_LENGTH ? value.substring(0, MAX_TARGET_LENGTH) : value;
    }
}
