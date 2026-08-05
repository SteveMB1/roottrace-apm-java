package io.roottrace.apm;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * A timed operation inside a {@link Transaction} — a DB query, an outbound
 * call. Closing it adds the duration to the transaction's span breakdown and
 * its trace-sample span list. Never throws into the host application.
 */
public final class Span implements AutoCloseable {

    static final int MAX_NAME_LENGTH = 200;
    static final int MAX_TYPE_LENGTH = 40;
    static final int MAX_SUBTYPE_LENGTH = 200;

    private static final Logger log = Logger.getLogger("io.roottrace.apm");
    private static final AtomicBoolean nameLengthWarned = new AtomicBoolean();
    private static final AtomicBoolean typeLengthWarned = new AtomicBoolean();
    private static final AtomicBoolean subtypeLengthWarned = new AtomicBoolean();

    private final Transaction transaction;
    private final String name;
    private final String type;
    private final String subtype;
    private final long startNanos = System.nanoTime();
    private final double startOffsetMs;
    private boolean closed;

    Span(Transaction transaction, String name, String type, String subtype) {
        this.transaction = transaction;
        if (name != null && name.length() > MAX_NAME_LENGTH) {
            warnOnce(nameLengthWarned, "RootTrace APM span names are limited to "
                    + MAX_NAME_LENGTH + " chars; longer names are truncated");
            name = name.substring(0, MAX_NAME_LENGTH);
        }
        this.name = name == null || name.isBlank() ? "unknown" : name;
        if (type != null && type.length() > MAX_TYPE_LENGTH) {
            warnOnce(typeLengthWarned, "RootTrace APM span types are limited to "
                    + MAX_TYPE_LENGTH + " chars; longer types are truncated");
            type = type.substring(0, MAX_TYPE_LENGTH);
        }
        this.type = type == null || type.isBlank() ? "custom" : type;
        if (subtype != null && subtype.length() > MAX_SUBTYPE_LENGTH) {
            warnOnce(subtypeLengthWarned, "RootTrace APM span subtypes are limited to "
                    + MAX_SUBTYPE_LENGTH + " chars; longer subtypes are truncated");
            subtype = subtype.substring(0, MAX_SUBTYPE_LENGTH);
        }
        this.subtype = subtype;
        this.startOffsetMs = transaction.offsetMs(startNanos);
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        try {
            transaction.addSpan(name, type, subtype,
                    startOffsetMs, (System.nanoTime() - startNanos) / 1_000_000.0);
        } catch (RuntimeException e) {
            log.log(Level.WARNING, "RootTrace APM failed to record a span", e);
        }
    }

    private static void warnOnce(AtomicBoolean warned, String message) {
        if (warned.compareAndSet(false, true)) {
            log.warning(message);
        }
    }
}
