package io.roottrace.apm;

import java.util.Map;

/** A monotonically increasing count; reported as (count, sum) per flush. */
public final class Counter {

    private final String name;
    private final Map<String, String> tags;
    private final String tagsKey;
    private final String unit;

    Counter(String name, Map<String, String> tags, String unit) {
        this.name = MetricBuffer.canonicalName(name);
        this.tags = MetricBuffer.canonicalTags(tags);
        this.tagsKey = MetricBuffer.tagsKey(this.tags);
        this.unit = unit;
    }

    public void add() {
        add(1.0);
    }

    public void add(double amount) {
        RootTraceApm.recordCounter(name, tags, tagsKey, unit, amount);
    }
}
