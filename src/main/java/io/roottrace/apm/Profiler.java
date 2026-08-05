package io.roottrace.apm;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.logging.Logger;

/**
 * A wall-clock sampling profiler over every thread. JDK only, no agent.
 *
 * <h2>Wall clock, and said so everywhere</h2>
 *
 * This measures where threads <em>are</em>, which includes time blocked on a
 * socket, a lock, or a database round trip. It is not CPU time, and nothing
 * here labels it as such: every profile it produces carries {@code wall}.
 *
 * <p>The JDK's own CPU-accurate mechanism is JFR's {@code jdk.ExecutionSample},
 * but consuming it in-process needs {@code jdk.jfr.consumer.RecordingStream}
 * from JDK 14 and this artifact targets 11. {@link Thread#getAllStackTraces()}
 * works on every supported JDK and sees threads that are parked, which is
 * frequently the actual answer to "why is my request slow".
 *
 * <h2>Turned on from the RootTrace UI, never from here</h2>
 *
 * Nothing in this class starts on its own. {@link Flusher} polls
 * {@code GET /api/apm/config} and constructs a Profiler only when the server
 * says profiling is enabled for this service, so switching it off during the
 * incident it is causing is a toggle rather than a redeploy.
 */
final class Profiler {

    private static final Logger log = Logger.getLogger("io.roottrace.apm");

    /** Deepest stack recorded. Bounded because a runaway recursion is a real thing. */
    private static final int MAX_FRAMES = 128;

    /** Distinct stacks held between uploads, past which new ones are dropped. */
    private static final int MAX_STACKS = 5000;

    private final ProfileSettings settings;
    private final Map<List<String>, long[]> counts = new HashMap<>();
    private final Object lock = new Object();
    private final Thread thread;

    private volatile boolean running;
    private long rounds;          // sampling passes actually taken
    private long busyNanos;       // time spent inside the sampler itself
    private long dropped;         // samples discarded once MAX_STACKS was reached
    private long windowStartNanos;

    Profiler(ProfileSettings settings) {
        this.settings = settings;
        this.windowStartNanos = System.nanoTime();
        this.thread = new Thread(this::loop, "roottrace-apm-profiler");
        this.thread.setDaemon(true);
    }

    void start() {
        running = true;
        thread.start();
    }

    void stop() {
        running = false;
        thread.interrupt();
    }

    private void loop() {
        long intervalNanos = 1_000_000_000L / settings.sampleRateHz();
        // An absolute schedule rather than a fixed sleep: the latter drifts by
        // however long each sample took, so a busy process would silently
        // sample slower than it claims.
        long nextAt = System.nanoTime() + intervalNanos;
        while (running) {
            long waitNanos = nextAt - System.nanoTime();
            if (waitNanos > 0) {
                try {
                    Thread.sleep(waitNanos / 1_000_000L, (int) (waitNanos % 1_000_000L));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
            long began = System.nanoTime();
            try {
                sample();
            } catch (RuntimeException e) {
                // Instrumentation failure must never reach the application.
                log.fine("RootTrace profiler sample failed: " + e);
            }
            long now = System.nanoTime();
            synchronized (lock) {
                busyNanos += now - began;
            }
            // Skip missed ticks outright instead of catching up, which under
            // load would spin the sampler at full speed.
            nextAt += intervalNanos;
            if (nextAt < now) {
                nextAt = now + intervalNanos;
            }
        }
    }

    private void sample() {
        Map<Thread, StackTraceElement[]> all = Thread.getAllStackTraces();
        Thread self = Thread.currentThread();
        synchronized (lock) {
            rounds++;
            for (Map.Entry<Thread, StackTraceElement[]> entry : all.entrySet()) {
                if (entry.getKey() == self) {
                    continue; // the profiler profiling itself is pure noise
                }
                StackTraceElement[] stack = entry.getValue();
                if (stack == null || stack.length == 0) {
                    continue;
                }
                int depth = Math.min(stack.length, MAX_FRAMES);
                List<String> frames = new ArrayList<>(depth);
                // getStackTrace is leaf-first; a flame graph is drawn root-first.
                for (int i = depth - 1; i >= 0; i--) {
                    frames.add(frameName(stack[i]));
                }
                long[] count = counts.get(frames);
                if (count != null) {
                    count[0]++;
                } else if (counts.size() < MAX_STACKS) {
                    counts.put(frames, new long[] {1});
                } else {
                    dropped++;
                }
            }
        }
    }

    /**
     * A frame's identity: class and method, deliberately without a line number.
     *
     * <p>A line number would give a method a new identity every time an edit
     * shifted it down, which would break diffing a flame graph across a
     * deploy — the one thing this feature exists for. A method that got slower
     * should read as the same method, slower.
     */
    static String frameName(StackTraceElement element) {
        return element.getClassName() + "." + element.getMethodName();
    }

    /**
     * The profile since the last drain, or null when nothing was sampled.
     *
     * @return the ingest payload body, ready for {@code POST /api/apm/profiles}
     */
    Map<String, Object> drain() {
        Map<List<String>, long[]> snapshot;
        long passes;
        long busy;
        long lost;
        long elapsedNanos;
        synchronized (lock) {
            if (counts.isEmpty() || rounds == 0) {
                return null;
            }
            snapshot = new HashMap<>(counts);
            counts.clear();
            passes = rounds;
            rounds = 0;
            busy = busyNanos;
            busyNanos = 0;
            lost = dropped;
            dropped = 0;
            long now = System.nanoTime();
            elapsedNanos = now - windowStartNanos;
            windowStartNanos = now;
        }
        if (lost > 0) {
            log.warning("RootTrace profiler dropped " + lost + " samples: more than "
                    + MAX_STACKS + " distinct stacks");
        }

        // Each sample is weighted by the period the sampler ACHIEVED, not the
        // one it asked for. Thread.getAllStackTraces is a safepoint operation
        // and a loaded JVM will not schedule it on time; at the nominal period
        // every duration would be understated by exactly the fraction of ticks
        // that were missed, so the totals would not add up to the window.
        double periodNanos = passes > 0 ? (double) elapsedNanos / passes : 0;

        List<Object> stacks = new ArrayList<>(snapshot.size());
        for (Map.Entry<List<String>, long[]> entry : snapshot.entrySet()) {
            Map<String, Object> stack = new LinkedHashMap<>();
            stack.put("frames", entry.getKey());
            stack.put("value", entry.getValue()[0] * periodNanos);
            stacks.add(stack);
        }

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("profile_type", "wall");
        payload.put("value_unit", "nanoseconds");
        payload.put("period_ms", periodNanos / 1_000_000d);
        payload.put("duration_ms", elapsedNanos / 1_000_000d);
        payload.put("sample_count", passes);
        payload.put("stacks", stacks);
        // Measured, not asserted. A profiler that claims an overhead it has
        // never checked is asking to be trusted on the one number the customer
        // cares about most. This one includes the sampling, because the
        // sampler is a thread this SDK owns.
        payload.put("overhead_percent",
                elapsedNanos > 0 ? Math.round(100_000d * busy / elapsedNanos) / 1000d : 0d);
        return payload;
    }
}
