package io.roottrace.apm;

import java.util.Map;

/** A point-in-time value; the last one set before a flush wins. */
public final class Gauge {

    private final String name;
    private final Map<String, String> tags;
    private final String tagsKey;
    private final String unit;

    Gauge(String name, Map<String, String> tags, String unit) {
        this.name = MetricBuffer.canonicalName(name);
        this.tags = MetricBuffer.canonicalTags(tags);
        this.tagsKey = MetricBuffer.tagsKey(this.tags);
        this.unit = unit;
    }

    public void set(double value) {
        RootTraceApm.recordGauge(name, tags, tagsKey, unit, value);
    }
}
