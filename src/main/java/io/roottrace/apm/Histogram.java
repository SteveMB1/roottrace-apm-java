package io.roottrace.apm;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Fixed-layout latency histogram, shared by every wrapper and the server:
 * a duration of d ms lands in bucket floor(log2(max(d, 0.001)) * 4) + 40,
 * clamped to [0, 127] — four buckets per doubling, spanning sub-microsecond
 * to a few hours. Ships as the optional "buckets" payload field mapping
 * stringified bucket index to count, alongside count/sum/min/max, so the
 * server can compute percentiles. Not thread-safe; callers already hold
 * their buffer's lock.
 */
final class Histogram {

    static final int BUCKET_COUNT = 128;

    private static final double LOG_2 = Math.log(2);

    private long[] counts; // allocated on first record; null means empty

    /** The contract's bucket index for a duration in milliseconds. */
    static int bucketIndex(double ms) {
        int i = (int) Math.floor(Math.log(Math.max(ms, 0.001)) / LOG_2 * 4) + 40;
        return Math.min(BUCKET_COUNT - 1, Math.max(0, i));
    }

    void record(double ms) {
        if (counts == null) {
            counts = new long[BUCKET_COUNT];
        }
        counts[bucketIndex(ms)]++;
    }

    /** Folds another histogram in; used by the merge-back after a failed send. */
    void merge(Histogram other) {
        if (other.counts == null) {
            return;
        }
        if (counts == null) {
            counts = new long[BUCKET_COUNT];
        }
        for (int i = 0; i < BUCKET_COUNT; i++) {
            counts[i] += other.counts[i];
        }
    }

    /** Non-empty buckets as {"index": count} for the payload, or null when empty. */
    Map<String, Long> toPayload() {
        if (counts == null) {
            return null;
        }
        Map<String, Long> buckets = new LinkedHashMap<>();
        for (int i = 0; i < BUCKET_COUNT; i++) {
            if (counts[i] != 0) {
                buckets.put(Integer.toString(i), counts[i]);
            }
        }
        return buckets.isEmpty() ? null : buckets;
    }
}
