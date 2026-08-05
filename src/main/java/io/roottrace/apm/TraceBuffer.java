package io.roottrace.apm;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Logger;

/**
 * Thread-safe accumulator for completed transactions, captured errors and
 * trace samples between flushes, mirroring {@link MetricBuffer}. Transactions
 * fold into groups keyed (name, type), errors group by fingerprint, and the
 * two slowest transactions of the cycle keep their full span lists as trace
 * samples.
 */
final class TraceBuffer {

    static final int MAX_TRANSACTION_GROUPS = 250;
    static final int MAX_BREAKDOWN_ROWS = 40;
    static final int MAX_ERRORS = 50;
    static final int MAX_SAMPLES = 2;
    static final int MAX_STACK_FRAMES = 50;
    static final int MAX_MESSAGE_LENGTH = 1000;
    static final int MAX_CULPRIT_LENGTH = 300;
    static final int MAX_ERROR_TYPE_LENGTH = 200;
    static final int MAX_FUNCTION_LENGTH = 300;
    static final int MAX_FILE_LENGTH = 1024;

    private static final Logger log = Logger.getLogger("io.roottrace.apm");
    private static final AtomicBoolean sha256Warned = new AtomicBoolean();

    // Stack frames from these packages are never the culprit.
    private static final String[] NON_APP_PREFIXES = {
            "java.", "javax.", "jdk.", "sun.", "com.sun.", "io.roottrace.apm.",
    };

    // Insertion-ordered so merge-back can treat unsent entries as the oldest.
    private LinkedHashMap<Map.Entry<String, String>, TransactionGroup> transactions =
            new LinkedHashMap<>();
    private LinkedHashMap<String, ErrorGroup> errors = new LinkedHashMap<>();
    private List<Sample> samples = new ArrayList<>();
    private boolean groupCapWarned;
    private boolean errorCapWarned;
    private boolean breakdownCapWarned;

    static final class TransactionGroup {
        final Map.Entry<String, String> key;
        final String name;
        final String type;
        long count;
        double sum;
        double min = Double.POSITIVE_INFINITY;
        double max = Double.NEGATIVE_INFINITY;
        long success;
        long failed;
        final Histogram buckets = new Histogram();
        final LinkedHashMap<Map.Entry<String, String>, SpanBreakdown> spans =
                new LinkedHashMap<>();

        TransactionGroup(Map.Entry<String, String> key, String name, String type) {
            this.key = key;
            this.name = name;
            this.type = type;
        }
    }

    /** One (type, subtype) row of a transaction's span-time breakdown. */
    static final class SpanBreakdown {
        final String type;
        final String subtype; // nullable
        long count;
        double sum;

        SpanBreakdown(String type, String subtype) {
            this.type = type;
            this.subtype = subtype;
        }
    }

    static final class ErrorGroup {
        final String fingerprint;
        final String type;
        final String message;
        final String culprit;
        final String transactionName; // nullable
        final List<Map<String, Object>> stack;
        long count;

        ErrorGroup(String fingerprint, String type, String message, String culprit,
                   String transactionName, List<Map<String, Object>> stack) {
            this.fingerprint = fingerprint;
            this.type = type;
            this.message = message;
            this.culprit = culprit;
            this.transactionName = transactionName;
            this.stack = stack;
        }
    }

    /** One completed transaction with its full span list, for the waterfall view. */
    static final class Sample {
        final String traceId;
        final String transactionName;
        final String transactionType;
        final double durationMs;
        final String startedAt;
        final String outcome;
        final int spansDropped;
        final List<SampleSpan> spans;
        final Map<String, Object> http; // request context, nullable

        Sample(String traceId, String transactionName, String transactionType, double durationMs,
               String startedAt, String outcome, int spansDropped, List<SampleSpan> spans,
               Map<String, Object> http) {
            this.traceId = traceId;
            this.transactionName = transactionName;
            this.transactionType = transactionType;
            this.durationMs = durationMs;
            this.startedAt = startedAt;
            this.outcome = outcome;
            this.spansDropped = spansDropped;
            this.spans = spans;
            this.http = http;
        }
    }

    static final class SampleSpan {
        final String name;
        final String type;
        final String subtype; // nullable
        final double startOffsetMs;
        final double durationMs;

        SampleSpan(String name, String type, String subtype, double startOffsetMs,
                   double durationMs) {
            this.name = name;
            this.type = type;
            this.subtype = subtype;
            this.startOffsetMs = startOffsetMs;
            this.durationMs = durationMs;
        }
    }

    /** Everything drained for one flush; merged back as a unit on send failure. */
    static final class Snapshot {
        final List<TransactionGroup> transactions;
        final List<ErrorGroup> errors;
        final List<Sample> samples;

        Snapshot(List<TransactionGroup> transactions, List<ErrorGroup> errors,
                 List<Sample> samples) {
            this.transactions = transactions;
            this.errors = errors;
            this.samples = samples;
        }

        boolean isEmpty() {
            return transactions.isEmpty() && errors.isEmpty() && samples.isEmpty();
        }

        int itemCount() {
            return transactions.size() + errors.size() + samples.size();
        }
    }

    synchronized void recordTransaction(String name, String type, double durationMs,
                                        boolean failed, Collection<SpanBreakdown> breakdown,
                                        Sample sample) {
        Map.Entry<String, String> key = groupKey(name, type);
        TransactionGroup group = transactions.get(key);
        if (group == null) {
            if (transactions.size() >= MAX_TRANSACTION_GROUPS) {
                if (!groupCapWarned) {
                    log.warning("RootTrace APM transaction buffer is full ("
                            + MAX_TRANSACTION_GROUPS + " groups); new transaction groups are"
                            + " dropped until the next flush");
                    groupCapWarned = true;
                }
                group = null;
            } else {
                group = new TransactionGroup(key, name, type);
                transactions.put(key, group);
            }
        }
        if (group != null) {
            group.count++;
            group.sum += durationMs;
            group.min = Math.min(group.min, durationMs);
            group.max = Math.max(group.max, durationMs);
            group.buckets.record(durationMs);
            if (failed) {
                group.failed++;
            } else {
                group.success++;
            }
            for (SpanBreakdown row : breakdown) {
                foldBreakdown(group, row.type, row.subtype, row.count, row.sum);
            }
        }
        // Even when its group was dropped at the cap, a slow transaction is
        // still the most useful one to sample.
        offerSample(sample);
    }

    /** Groups the throwable by fingerprint; new fingerprints past the cap are dropped. */
    void captureError(Throwable exception, String transactionName) {
        // Built outside the lock; getStackTrace() clones and can be slow.
        String type = clip(exception.getClass().getName(), MAX_ERROR_TYPE_LENGTH);
        String message = exception.getMessage();
        message = clip(message == null ? "" : message, MAX_MESSAGE_LENGTH);
        StackTraceElement[] stack = exception.getStackTrace();
        String culprit = clip(culprit(stack, type), MAX_CULPRIT_LENGTH);
        recordError(new ErrorGroup(fingerprint(type, culprit, stack), type, message, culprit,
                transactionName, frames(stack)));
    }

    private synchronized void recordError(ErrorGroup fresh) {
        ErrorGroup group = errors.get(fresh.fingerprint);
        if (group == null) {
            if (errors.size() >= MAX_ERRORS) {
                if (!errorCapWarned) {
                    log.warning("RootTrace APM error buffer is full (" + MAX_ERRORS
                            + " distinct errors); new error groups are dropped until the"
                            + " next flush");
                    errorCapWarned = true;
                }
                return;
            }
            errors.put(fresh.fingerprint, fresh);
            group = fresh;
        }
        group.count++;
    }

    /** Swaps out the accumulated state and resets the per-cycle warnings. */
    synchronized Snapshot drain() {
        Snapshot snapshot = new Snapshot(new ArrayList<>(transactions.values()),
                new ArrayList<>(errors.values()), samples);
        transactions = new LinkedHashMap<>();
        errors = new LinkedHashMap<>();
        samples = new ArrayList<>();
        groupCapWarned = false;
        errorCapWarned = false;
        breakdownCapWarned = false;
        return snapshot;
    }

    /**
     * Folds unsent state back in after a failed send. Transaction groups and
     * error counts add; unsent samples re-compete for the two slowest slots.
     * Groups that no longer fit under the caps are dropped with a warning.
     */
    synchronized void mergeBack(Snapshot unsent) {
        int dropped = 0;
        for (TransactionGroup old : unsent.transactions) {
            TransactionGroup live = transactions.get(old.key);
            if (live == null) {
                if (transactions.size() >= MAX_TRANSACTION_GROUPS) {
                    dropped++;
                    continue;
                }
                transactions.put(old.key, old);
            } else {
                live.count += old.count;
                live.sum += old.sum;
                live.min = Math.min(live.min, old.min);
                live.max = Math.max(live.max, old.max);
                live.buckets.merge(old.buckets);
                live.success += old.success;
                live.failed += old.failed;
                for (SpanBreakdown row : old.spans.values()) {
                    foldBreakdown(live, row.type, row.subtype, row.count, row.sum);
                }
            }
        }
        for (ErrorGroup old : unsent.errors) {
            ErrorGroup live = errors.get(old.fingerprint);
            if (live == null) {
                if (errors.size() >= MAX_ERRORS) {
                    dropped++;
                    continue;
                }
                errors.put(old.fingerprint, old);
            } else {
                live.count += old.count;
            }
        }
        for (Sample sample : unsent.samples) {
            offerSample(sample);
        }
        if (dropped > 0) {
            log.warning("RootTrace APM dropped " + dropped + " unsent transaction or error"
                    + " groups: buffer at its cap");
        }
    }

    /** Number of transaction groups, error groups and samples currently buffered. */
    synchronized int size() {
        return transactions.size() + errors.size() + samples.size();
    }

    private void foldBreakdown(TransactionGroup group, String type, String subtype, long count,
                               double sum) {
        Map.Entry<String, String> key = breakdownKey(type, subtype);
        SpanBreakdown row = group.spans.get(key);
        if (row == null) {
            if (group.spans.size() >= MAX_BREAKDOWN_ROWS) {
                if (!breakdownCapWarned) {
                    log.warning("RootTrace APM keeps at most " + MAX_BREAKDOWN_ROWS
                            + " span breakdown rows per transaction group; extra"
                            + " (type, subtype) combinations are dropped");
                    breakdownCapWarned = true;
                }
                return;
            }
            row = new SpanBreakdown(type, subtype);
            group.spans.put(key, row);
        }
        row.count += count;
        row.sum += sum;
    }

    /** Keeps at most {@link #MAX_SAMPLES}; a new sample evicts the fastest kept one. */
    private void offerSample(Sample candidate) {
        if (samples.size() < MAX_SAMPLES) {
            samples.add(candidate);
            return;
        }
        int fastest = 0;
        for (int i = 1; i < samples.size(); i++) {
            if (samples.get(i).durationMs < samples.get(fastest).durationMs) {
                fastest = i;
            }
        }
        if (candidate.durationMs > samples.get(fastest).durationMs) {
            samples.set(fastest, candidate);
        }
    }

    static Map.Entry<String, String> groupKey(String name, String type) {
        return new AbstractMap.SimpleImmutableEntry<>(name, type);
    }

    static Map.Entry<String, String> breakdownKey(String type, String subtype) {
        return new AbstractMap.SimpleImmutableEntry<>(type, subtype == null ? "" : subtype);
    }

    /** Truncates a value over the protocol's length limit for its field. */
    static String clip(String s, int max) {
        if (s == null || s.length() <= max) {
            return s;
        }
        return s.substring(0, max);
    }

    /**
     * First 16 hex chars of SHA-256 over type + culprit + the top (innermost)
     * five frames as "file:function", per PROTOCOL.md. Stable across restarts.
     */
    static String fingerprint(String type, String culprit, StackTraceElement[] stack) {
        StringBuilder sb = new StringBuilder(type).append('\n').append(culprit).append('\n');
        for (int i = 0; i < Math.min(stack.length, 5); i++) {
            StackTraceElement frame = stack[i];
            String file = clip(frame.getFileName(), MAX_FILE_LENGTH);
            sb.append(file == null ? "" : file).append(':').append(function(frame)).append('\n');
        }
        byte[] input = sb.toString().getBytes(StandardCharsets.UTF_8);
        byte[] digest;
        try {
            digest = MessageDigest.getInstance("SHA-256").digest(input);
        } catch (NoSuchAlgorithmException e) {
            // Every JVM ships SHA-256; degrade to a weaker but stable hash.
            if (sha256Warned.compareAndSet(false, true)) {
                log.warning("RootTrace APM could not load SHA-256 for error fingerprints;"
                        + " falling back to a non-cryptographic hash: " + e);
            }
            return String.format("%016x", (long) sb.toString().hashCode());
        }
        StringBuilder hex = new StringBuilder(16);
        for (int i = 0; i < 8; i++) {
            hex.append(String.format("%02x", digest[i]));
        }
        return hex.toString();
    }

    /** Topmost application frame as Class.method; the error type when none exists. */
    private static String culprit(StackTraceElement[] stack, String type) {
        for (StackTraceElement frame : stack) {
            if (isApplicationFrame(frame.getClassName())) {
                return function(frame);
            }
        }
        return stack.length > 0 ? function(stack[0]) : type;
    }

    private static boolean isApplicationFrame(String className) {
        for (String prefix : NON_APP_PREFIXES) {
            if (className.startsWith(prefix)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Payload frames, outermost first. Java stack traces are innermost first,
     * so the innermost {@link #MAX_STACK_FRAMES} — the ones nearest the throw
     * site — are kept and reversed.
     */
    private static List<Map<String, Object>> frames(StackTraceElement[] stack) {
        int kept = Math.min(stack.length, MAX_STACK_FRAMES);
        List<Map<String, Object>> frames = new ArrayList<>(kept);
        for (int i = kept - 1; i >= 0; i--) {
            StackTraceElement element = stack[i];
            Map<String, Object> frame = new LinkedHashMap<>();
            frame.put("function", function(element));
            frame.put("file", clip(element.getFileName(), MAX_FILE_LENGTH)); // Json skips nulls
            frame.put("line", element.getLineNumber() >= 0 ? element.getLineNumber() : null);
            frames.add(frame);
        }
        return frames;
    }

    private static String function(StackTraceElement frame) {
        return clip(frame.getClassName() + "." + frame.getMethodName(), MAX_FUNCTION_LENGTH);
    }
}
