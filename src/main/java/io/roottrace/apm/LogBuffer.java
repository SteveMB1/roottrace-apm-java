package io.roottrace.apm;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.logging.Logger;

/**
 * Thread-safe FIFO of log records between flushes, capped at
 * {@link #MAX_ENTRIES} with drop-oldest, matching the Python and Node.js
 * wrappers.
 *
 * <p>Unlike {@link MetricBuffer} there is no aggregation: a log record is an
 * event, not a value to fold. Dropping the oldest is deliberate — when an app
 * is logging faster than the flush interval drains, the records that matter
 * are the recent ones, and the alternative (block the caller) would make the
 * wrapper the reason the app stalled.
 */
final class LogBuffer {

    /** The server's per-request cap on log entries (roottrace_logs_api). */
    static final int MAX_ENTRIES = 500;

    private static final Logger log = Logger.getLogger("io.roottrace.apm");

    private final List<Map<String, Object>> entries = new ArrayList<>();
    private long dropped;
    private boolean capWarned;

    /** Appends one record, dropping the oldest if the buffer is full. */
    synchronized void record(Map<String, Object> entry) {
        if (entries.size() >= MAX_ENTRIES) {
            entries.remove(0);
            dropped++;
            if (!capWarned) {
                capWarned = true;
                log.warning("RootTrace APM log buffer is full at " + MAX_ENTRIES
                        + " records; dropping the oldest until the next flush");
            }
        }
        entries.add(entry);
    }

    /** Removes and returns everything buffered. */
    synchronized Collection<Map<String, Object>> drain() {
        if (entries.isEmpty()) {
            return List.of();
        }
        List<Map<String, Object>> snapshot = new ArrayList<>(entries);
        entries.clear();
        capWarned = false;
        return snapshot;
    }

    /**
     * Returns unsent records to the front of the buffer, ahead of whatever
     * arrived while the send was in flight, so the buffer stays in time order.
     * Over the cap, the oldest go — the same rule as {@link #record}.
     */
    synchronized void mergeBack(Collection<Map<String, Object>> unsent) {
        if (unsent.isEmpty()) {
            return;
        }
        List<Map<String, Object>> combined = new ArrayList<>(unsent);
        combined.addAll(entries);
        int overflow = combined.size() - MAX_ENTRIES;
        if (overflow > 0) {
            combined = new ArrayList<>(combined.subList(overflow, combined.size()));
            dropped += overflow;
        }
        entries.clear();
        entries.addAll(combined);
    }

    synchronized int size() {
        return entries.size();
    }

    /** Records dropped to the cap since init; for the flush log line. */
    synchronized long dropped() {
        return dropped;
    }
}
