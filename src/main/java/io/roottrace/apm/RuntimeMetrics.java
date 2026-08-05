package io.roottrace.apm;

import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.lang.management.MemoryUsage;
import java.lang.management.OperatingSystemMXBean;
import java.lang.management.RuntimeMXBean;
import java.lang.management.ThreadMXBean;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Appends the JVM runtime metrics from the protocol to each drained snapshot.
 * The set is fixed and small, so it bypasses the buffer's entry cap: a full
 * buffer can never starve it, and the buffer's {@link MetricBuffer#RUNTIME_HEADROOM}
 * keeps the combined payload under the server's per-request limit.
 */
final class RuntimeMetrics {

    private static final Logger log = Logger.getLogger("io.roottrace.apm");
    private static final Map<String, String> NO_TAGS = Collections.emptyMap();

    private static final Path PROC_SELF_STATUS = Paths.get("/proc/self/status");

    private final MemoryMXBean memory = ManagementFactory.getMemoryMXBean();
    private final ThreadMXBean threads = ManagementFactory.getThreadMXBean();
    private final RuntimeMXBean runtime = ManagementFactory.getRuntimeMXBean();
    private final OperatingSystemMXBean os = ManagementFactory.getOperatingSystemMXBean();
    // com.sun.management.OperatingSystemMXBean#getProcessCpuLoad, or null on
    // JVMs without the HotSpot extension (see lookupProcessCpuLoad).
    private final Method processCpuLoad = lookupProcessCpuLoad(os);
    // Linux only; other platforms omit process.memory.rss_bytes entirely.
    private final boolean procStatusReadable = Files.isReadable(PROC_SELF_STATUS);

    private long lastGcCount;
    private long lastGcTimeMs;

    RuntimeMetrics() {
        lastGcCount = gcCount();
        lastGcTimeMs = gcTimeMs();
    }

    /** Returns the drained entries plus this cycle's runtime metrics. */
    List<MetricBuffer.Entry> collect(Collection<MetricBuffer.Entry> drained) {
        List<MetricBuffer.Entry> combined = new ArrayList<>(drained);
        try {
            MemoryUsage heap = memory.getHeapMemoryUsage();
            fold(combined, gauge("jvm.memory.heap_used_bytes", "bytes", heap.getUsed()));
            if (heap.getMax() >= 0) { // -1 when the heap is unbounded
                fold(combined, gauge("jvm.memory.heap_max_bytes", "bytes", heap.getMax()));
            }

            long gcCount = gcCount();
            long gcTimeMs = gcTimeMs();
            fold(combined, counter("jvm.gc.collections", null, gcCount - lastGcCount));
            fold(combined, counter("jvm.gc.time_ms", "ms", gcTimeMs - lastGcTimeMs));
            // Advance the baselines only now that the deltas are in the snapshot.
            lastGcCount = gcCount;
            lastGcTimeMs = gcTimeMs;

            fold(combined, gauge("jvm.threads.count", null, threads.getThreadCount()));
            fold(combined, gauge("process.uptime_seconds", "s", runtime.getUptime() / 1000.0));

            double cpu = processCpuPercent();
            if (cpu >= 0) {
                fold(combined, gauge("process.cpu.percent", "percent", cpu));
            }
            long rss = residentSetBytes();
            if (rss >= 0) {
                fold(combined, gauge("process.memory.rss_bytes", "bytes", rss));
            }
        } catch (RuntimeException e) {
            log.log(Level.WARNING, "RootTrace APM runtime metrics collection failed", e);
        }
        return combined;
    }

    /**
     * A failed send merges runtime entries back into the buffer, so the next
     * drain can already contain one for this name. Fold instead of appending a
     * duplicate: counters add their unsent delta, gauges keep the fresh value.
     */
    private static void fold(List<MetricBuffer.Entry> combined, MetricBuffer.Entry fresh) {
        for (MetricBuffer.Entry existing : combined) {
            if (!existing.key.equals(fresh.key) || !existing.kind.equals(fresh.kind)) {
                continue;
            }
            if ("counter".equals(fresh.kind)) {
                // GC deltas are bounded by uptime; plain addition cannot overflow.
                existing.count += fresh.count;
                existing.sum += fresh.sum;
            } else {
                existing.value = fresh.value;
            }
            return;
        }
        combined.add(fresh);
    }

    private static MetricBuffer.Entry gauge(String name, String unit, double value) {
        MetricBuffer.Entry e = newEntry(name, "gauge", unit);
        e.value = value;
        return e;
    }

    private static MetricBuffer.Entry counter(String name, String unit, double amount) {
        MetricBuffer.Entry e = newEntry(name, "counter", unit);
        e.count = 1;
        e.sum = amount;
        return e;
    }

    private static MetricBuffer.Entry newEntry(String name, String kind, String unit) {
        return new MetricBuffer.Entry(MetricBuffer.entryKey(name, ""), name, kind, unit, NO_TAGS);
    }

    /**
     * {@code com.sun.management.OperatingSystemMXBean#getProcessCpuLoad},
     * resolved reflectively: the interface lives in the jdk.management module
     * and non-HotSpot JVMs may not ship it, so a static reference could fail
     * to link. Null when unavailable; process.cpu.percent is then skipped
     * silently.
     */
    private static Method lookupProcessCpuLoad(OperatingSystemMXBean os) {
        try {
            Class<?> extended = Class.forName("com.sun.management.OperatingSystemMXBean");
            if (!extended.isInstance(os)) {
                return null;
            }
            return extended.getMethod("getProcessCpuLoad");
        } catch (Exception | LinkageError e) {
            return null;
        }
    }

    /** Process CPU as a 0-100 percentage, or -1 when the JVM cannot report one. */
    private double processCpuPercent() {
        if (processCpuLoad == null) {
            return -1;
        }
        try {
            double load = ((Number) processCpuLoad.invoke(os)).doubleValue();
            // Negative means "no reading yet" (typically the first call).
            return load < 0 ? -1 : load * 100.0;
        } catch (ReflectiveOperationException | RuntimeException e) {
            return -1;
        }
    }

    /** Resident set size from /proc/self/status (Linux), or -1 elsewhere. */
    private long residentSetBytes() {
        if (!procStatusReadable) {
            return -1;
        }
        try {
            for (String line : Files.readAllLines(PROC_SELF_STATUS)) {
                if (!line.startsWith("VmRSS:")) {
                    continue;
                }
                // "VmRSS:      123456 kB" — the kernel always reports kB.
                String[] parts = line.substring("VmRSS:".length()).trim().split("\\s+");
                return Long.parseLong(parts[0]) * 1024;
            }
        } catch (Exception e) {
            // Unreadable or unexpectedly formatted this cycle; skip the metric.
        }
        return -1;
    }

    private static long gcCount() {
        long total = 0;
        for (GarbageCollectorMXBean gc : ManagementFactory.getGarbageCollectorMXBeans()) {
            long count = gc.getCollectionCount();
            if (count > 0) {
                total += count;
            }
        }
        return total;
    }

    private static long gcTimeMs() {
        long total = 0;
        for (GarbageCollectorMXBean gc : ManagementFactory.getGarbageCollectorMXBeans()) {
            long time = gc.getCollectionTime();
            if (time > 0) {
                total += time;
            }
        }
        return total;
    }
}
