package io.roottrace.apm;

import java.util.AbstractMap;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Logger;

/**
 * Thread-safe accumulator for metric aggregates between flushes. Entries are
 * keyed by (name, canonical tags) — the first kind recorded for a key wins,
 * matching the Python wrapper — and capped at {@link #MAX_USER_ENTRIES} distinct
 * combinations per flush cycle.
 */
final class MetricBuffer {

    /** The server's per-request cap on metric entries. */
    static final int MAX_ENTRIES = 500;
    /**
     * Headroom under {@link #MAX_ENTRIES} for the runtime metrics appended
     * after drain(). {@link RuntimeMetrics} emits exactly this many, so a new
     * one must bump this constant too: overshooting the server's cap gets the
     * whole flush rejected.
     */
    static final int RUNTIME_HEADROOM = 8;
    static final int MAX_USER_ENTRIES = MAX_ENTRIES - RUNTIME_HEADROOM;
    static final int MAX_TAG_KEYS = 8;
    static final int MAX_NAME_LENGTH = 200;

    private static final Logger log = Logger.getLogger("io.roottrace.apm");

    // Instrument-creation warnings: once per process, from any thread.
    private static final AtomicBoolean nullTagWarned = new AtomicBoolean();
    private static final AtomicBoolean tagCapWarned = new AtomicBoolean();
    private static final AtomicBoolean nameLengthWarned = new AtomicBoolean();
    private static final AtomicBoolean nullNameWarned = new AtomicBoolean();
    private static final AtomicBoolean reservedNameWarned = new AtomicBoolean();

    // Insertion-ordered so merge-back can treat unsent entries as the oldest.
    private LinkedHashMap<Map.Entry<String, String>, Entry> entries = new LinkedHashMap<>();
    private boolean capWarned;
    private boolean nonFiniteWarned;
    private boolean overflowWarned;
    private boolean kindConflictWarned;

    static final class Entry {
        final Map.Entry<String, String> key;
        final String name;
        final String kind;
        final String unit; // nullable
        final Map<String, String> tags;
        long count;
        double sum;
        double min = Double.POSITIVE_INFINITY;
        double max = Double.NEGATIVE_INFINITY;
        double value;
        final Histogram buckets = new Histogram(); // populated for timers only

        Entry(Map.Entry<String, String> key, String name, String kind, String unit,
              Map<String, String> tags) {
            this.key = key;
            this.name = name;
            this.kind = kind;
            this.unit = unit;
            this.tags = tags;
        }
    }

    synchronized void recordCounter(String name, Map<String, String> tags, String tagsKey,
                                    String unit, double amount) {
        Entry e = entry(name, "counter", unit, tags, tagsKey, amount);
        if (e != null) {
            e.count++;
            e.sum = accumulate(e.sum, amount, name);
        }
    }

    synchronized void recordGauge(String name, Map<String, String> tags, String tagsKey,
                                  String unit, double value) {
        Entry e = entry(name, "gauge", unit, tags, tagsKey, value);
        if (e != null) {
            e.value = value;
        }
    }

    synchronized void recordTimer(String name, Map<String, String> tags, String tagsKey,
                                  String unit, double ms) {
        Entry e = entry(name, "timer", unit, tags, tagsKey, ms);
        if (e != null) {
            e.count++;
            e.sum = accumulate(e.sum, ms, name);
            e.min = Math.min(e.min, ms);
            e.max = Math.max(e.max, ms);
            e.buckets.record(ms);
        }
    }

    private Entry entry(String name, String kind, String unit, Map<String, String> tags,
                        String tagsKey, double value) {
        if (name == null || name.isBlank()) {
            warnOnce(nullNameWarned,
                    "RootTrace APM dropped recordings with a null or blank metric name");
            return null;
        }
        if ("errors.count".equals(name)) {
            // Reserved per PROTOCOL.md: the server folds captured errors into
            // this counter itself and skips user metrics with the name.
            warnOnce(reservedNameWarned, "RootTrace APM metric name \"errors.count\" is"
                    + " reserved for error rollups; recordings are dropped");
            return null;
        }
        if (!Double.isFinite(value)) {
            if (!nonFiniteWarned) {
                log.warning("RootTrace APM dropped a non-finite value for \"" + name + "\"");
                nonFiniteWarned = true;
            }
            return null;
        }
        Map.Entry<String, String> key = entryKey(name, tagsKey);
        Entry e = entries.get(key);
        if (e == null) {
            if (entries.size() >= MAX_USER_ENTRIES) {
                if (!capWarned) {
                    log.warning("RootTrace APM metric buffer is full (" + MAX_USER_ENTRIES
                            + " entries); new metric series are dropped until the next flush");
                    capWarned = true;
                }
                return null;
            }
            e = new Entry(key, name, kind, unit, tags);
            entries.put(key, e);
        } else if (!e.kind.equals(kind)) {
            if (!kindConflictWarned) {
                log.warning("RootTrace APM metric \"" + name + "\" is a " + e.kind
                        + "; ignoring " + kind + " recordings");
                kindConflictWarned = true;
            }
            return null;
        }
        return e;
    }

    /** Adds delta to sum, keeping the previous sum if the result would be non-finite. */
    private double accumulate(double sum, double delta, String name) {
        double next = sum + delta;
        if (!Double.isFinite(next)) {
            if (!overflowWarned) {
                log.warning("RootTrace APM sum for \"" + name
                        + "\" would overflow; keeping the previous sum");
                overflowWarned = true;
            }
            return sum;
        }
        return next;
    }

    /** Swaps out the accumulated entries and resets the per-cycle warnings. */
    synchronized Collection<Entry> drain() {
        Collection<Entry> drained = entries.values();
        entries = new LinkedHashMap<>();
        capWarned = false;
        nonFiniteWarned = false;
        overflowWarned = false;
        kindConflictWarned = false;
        return drained;
    }

    /**
     * Folds unsent aggregates back in after a failed send. Counter and timer
     * stats add; gauges keep the newer live value; a key re-recorded under a
     * different kind keeps the live entry. Entries that no longer fit under
     * the cap are the oldest data, so they are dropped with a warning.
     */
    synchronized void mergeBack(Collection<Entry> unsent) {
        int dropped = 0;
        for (Entry old : unsent) {
            Entry live = entries.get(old.key);
            if (live == null) {
                if (entries.size() >= MAX_USER_ENTRIES) {
                    dropped++;
                    continue;
                }
                entries.put(old.key, old);
            } else if (!live.kind.equals(old.kind)) {
                dropped++;
            } else if (!live.kind.equals("gauge")) {
                live.count += old.count;
                live.sum = accumulate(live.sum, old.sum, live.name);
                live.min = Math.min(live.min, old.min);
                live.max = Math.max(live.max, old.max);
                live.buckets.merge(old.buckets); // no-op for counters: theirs stay empty
            }
        }
        if (dropped > 0) {
            log.warning("RootTrace APM dropped " + dropped + " unsent metric entries: buffer at"
                    + " its " + MAX_USER_ENTRIES + "-entry cap or the metric kind changed");
        }
    }

    /** Number of distinct series currently buffered. */
    synchronized int size() {
        return entries.size();
    }

    /** Buffer key, shared with {@link RuntimeMetrics} so merge-back keys line up. */
    static Map.Entry<String, String> entryKey(String name, String tagsKey) {
        return new AbstractMap.SimpleImmutableEntry<>(name, tagsKey);
    }

    /**
     * Sorted, unmodifiable copy of the caller's tags (empty map for null).
     * Copies defensively — instrument factories must never throw into the
     * host application: null keys and null values are skipped, and only the
     * first {@link #MAX_TAG_KEYS} keys in sorted order are kept.
     */
    static Map<String, String> canonicalTags(Map<String, String> tags) {
        if (tags == null || tags.isEmpty()) {
            return Collections.emptyMap();
        }
        TreeMap<String, String> sorted = new TreeMap<>();
        try {
            for (Map.Entry<String, String> tag : tags.entrySet()) {
                if (tag.getKey() == null || tag.getValue() == null) {
                    warnOnce(nullTagWarned,
                            "RootTrace APM dropped a tag with a null key or value");
                    continue;
                }
                sorted.put(tag.getKey(), tag.getValue());
            }
        } catch (RuntimeException e) {
            log.warning("RootTrace APM could not copy a tag map, keeping the " + sorted.size()
                    + " tags copied so far: " + e);
        }
        if (sorted.isEmpty()) {
            return Collections.emptyMap();
        }
        if (sorted.size() > MAX_TAG_KEYS) {
            warnOnce(tagCapWarned, "RootTrace APM allows at most " + MAX_TAG_KEYS
                    + " tag keys; extra keys are dropped");
            while (sorted.size() > MAX_TAG_KEYS) {
                sorted.pollLastEntry();
            }
        }
        return Collections.unmodifiableMap(sorted);
    }

    /** Truncates metric names over the protocol's {@link #MAX_NAME_LENGTH}-char limit. */
    static String canonicalName(String name) {
        if (name == null || name.length() <= MAX_NAME_LENGTH) {
            return name;
        }
        warnOnce(nameLengthWarned, "RootTrace APM metric names are limited to "
                + MAX_NAME_LENGTH + " chars; longer names are truncated");
        return name.substring(0, MAX_NAME_LENGTH);
    }

    private static void warnOnce(AtomicBoolean warned, String message) {
        if (warned.compareAndSet(false, true)) {
            log.warning(message);
        }
    }

    /**
     * Canonical "k=v,k=v" form; expects tags already sorted by key. Per
     * PROTOCOL.md, "%", "=" and "," in keys and values are percent-encoded
     * so distinct tag maps can never collide.
     */
    static String tagsKey(Map<String, String> tags) {
        if (tags.isEmpty()) {
            return "";
        }
        StringBuilder sb = new StringBuilder();
        for (Map.Entry<String, String> tag : tags.entrySet()) {
            if (sb.length() > 0) {
                sb.append(',');
            }
            sb.append(escapeTagsKeyPart(tag.getKey()))
                    .append('=')
                    .append(escapeTagsKeyPart(tag.getValue()));
        }
        return sb.toString();
    }

    /** Percent-encodes "%" first, then "=" and ",", matching the server's tags_key. */
    private static String escapeTagsKeyPart(String s) {
        return s.replace("%", "%25").replace("=", "%3D").replace(",", "%2C");
    }
}
