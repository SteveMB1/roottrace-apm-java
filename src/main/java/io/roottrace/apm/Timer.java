package io.roottrace.apm;

import java.util.Map;
import java.util.function.Supplier;

/**
 * Duration statistics; reported as (count, sum, min, max) plus a latency
 * histogram — the fixed log2 bucketing shared by every wrapper — per flush.
 */
public final class Timer {

    private final String name;
    private final Map<String, String> tags;
    private final String tagsKey;
    private final String unit;

    Timer(String name, Map<String, String> tags, String unit) {
        this.name = MetricBuffer.canonicalName(name);
        this.tags = MetricBuffer.canonicalTags(tags);
        this.tagsKey = MetricBuffer.tagsKey(this.tags);
        this.unit = unit;
    }

    public void record(double ms) {
        RootTraceApm.recordTimer(name, tags, tagsKey, unit, ms);
    }

    /** Starts a span for try-with-resources; closing it records the elapsed time. */
    public Span start() {
        return new Span();
    }

    public void time(Runnable task) {
        // try/finally instead of try-with-resources: the span exists only for
        // its close() side effect, which -Xlint:try would flag.
        Span span = start();
        try {
            task.run();
        } finally {
            span.close();
        }
    }

    public <T> T time(Supplier<T> task) {
        Span span = start();
        try {
            return task.get();
        } finally {
            span.close();
        }
    }

    public final class Span implements AutoCloseable {
        private final long startNanos = System.nanoTime();
        private boolean closed;

        private Span() {
        }

        @Override
        public void close() {
            if (closed) {
                return;
            }
            closed = true;
            record((System.nanoTime() - startNanos) / 1_000_000.0);
        }
    }
}
