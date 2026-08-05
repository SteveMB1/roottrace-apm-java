package io.roottrace.apm;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * Builds the wire shape of one log record. Shared by {@link RootTraceApm#log}
 * and the optional Logback appender so both produce identical records — the
 * appender is a source of records, not a second contract.
 *
 * <p>The shape matches the Python and Node.js wrappers exactly:
 * {@code {service, level, message, logger, timestamp, trace_id?, attrs?}}.
 */
final class LogRecordBuilder {

    /** The server truncates at this too; doing it here keeps the payload small. */
    static final int MAX_MESSAGE_LENGTH = 8192;
    /** roottrace_logs_api caps attrs at 16 keys / 512 chars and silently drops the rest. */
    static final int MAX_ATTR_KEYS = 16;
    static final int MAX_ATTR_VALUE_LENGTH = 512;

    /**
     * Attribute keys whose value is replaced with [REDACTED]. Mirrors
     * _SECRET_ATTR_RE in the Python wrapper. This is a key-name heuristic and
     * nothing more: it stops the obvious accident of logging a token in a
     * structured field, and it cannot stop a secret pasted into a message.
     */
    private static final Pattern SECRET_ATTR = Pattern.compile(
            "(?i)(password|passwd|pwd|secret|token|api[-_]?key|authorization"
                    + "|credential|private[-_]?key|cookie|session)");

    /** What the server accepts: warning->warn and critical->fatal are normalized there. */
    private static final String DEFAULT_LEVEL = "info";

    private LogRecordBuilder() {
    }

    /**
     * @param service   the configured service name
     * @param level     free-form; the server normalizes and rejects unknowns
     * @param message   truncated at {@link #MAX_MESSAGE_LENGTH}
     * @param logger    nullable logger/category name
     * @param timestamp nullable; now if absent
     * @param attrs     nullable structured fields
     * @param traceId   nullable; set when a transaction is active
     */
    static Map<String, Object> build(String service, String level, String message, String logger,
                                     Instant timestamp, Map<String, ?> attrs, String traceId) {
        Map<String, Object> entry = new LinkedHashMap<>();
        entry.put("service", service);
        entry.put("level", normalizeLevel(level));
        entry.put("message", truncate(message, MAX_MESSAGE_LENGTH));
        entry.put("logger", logger); // Json skips null fields
        entry.put("timestamp", (timestamp == null ? Instant.now() : timestamp).toString());
        entry.put("trace_id", traceId); // Json skips null fields
        Map<String, Object> clean = cleanAttrs(attrs);
        if (!clean.isEmpty()) {
            entry.put("attrs", clean);
        }
        return entry;
    }

    /** The level for the current thread's transaction, or null when there is none. */
    static String currentTraceId() {
        try {
            Transaction active = Transaction.current();
            return active == null ? null : active.traceId();
        } catch (RuntimeException e) {
            return null; // correlation is a nicety; never fail a log over it
        }
    }

    private static String normalizeLevel(String level) {
        if (level == null || level.isBlank()) {
            return DEFAULT_LEVEL;
        }
        return level.trim().toLowerCase(Locale.ROOT);
    }

    private static String truncate(String value, int max) {
        if (value == null) {
            return "";
        }
        return value.length() <= max ? value : value.substring(0, max);
    }

    /**
     * An attribute key the server will actually store, or null to skip it.
     *
     * <p>Mongo field names cannot contain "." or start with "$", so the logs
     * API drops such keys outright -- silently, since the record itself is
     * still accepted. An MDC key of "user.id" would therefore just vanish.
     * Rewriting the dots keeps the value: a renamed field is recoverable, a
     * dropped one is not. "$" keys are dropped rather than rewritten because a
     * leading "$" is far more likely to be a mistake than a name worth saving.
     */
    private static String attrKey(String key) {
        if (key == null || key.isBlank()) {
            return null;
        }
        String name = key.trim();
        if (name.startsWith("$") || name.indexOf('\0') >= 0) {
            return null;
        }
        return name.indexOf('.') >= 0 ? name.replace('.', '_') : name;
    }

    /**
     * Scalars ride as-is; everything else becomes its toString(). Secret-looking
     * keys are redacted. Past {@link #MAX_ATTR_KEYS} the rest are dropped here
     * rather than sent for the server to drop silently.
     */
    private static Map<String, Object> cleanAttrs(Map<String, ?> attrs) {
        Map<String, Object> clean = new LinkedHashMap<>();
        if (attrs == null || attrs.isEmpty()) {
            return clean;
        }
        for (Map.Entry<String, ?> e : attrs.entrySet()) {
            if (clean.size() >= MAX_ATTR_KEYS) {
                break;
            }
            String key = attrKey(e.getKey());
            if (key == null) {
                continue;
            }
            Object value = e.getValue();
            if (SECRET_ATTR.matcher(key).find()) {
                clean.put(key, "[REDACTED]");
            } else if (value == null) {
                clean.put(key, null);
            } else if (value instanceof String) {
                clean.put(key, truncate((String) value, MAX_ATTR_VALUE_LENGTH));
            } else if (value instanceof Number || value instanceof Boolean) {
                clean.put(key, value);
            } else {
                clean.put(key, truncate(String.valueOf(value), MAX_ATTR_VALUE_LENGTH));
            }
        }
        return clean;
    }
}
