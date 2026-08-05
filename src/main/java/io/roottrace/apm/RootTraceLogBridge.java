package io.roottrace.apm;

import java.time.Instant;
import java.util.Map;

/**
 * Internal bridge letting the optional logging-framework appenders, which live
 * in subpackages, hand records to the buffer.
 *
 * <p>Public only because Java package-private does not cross a package
 * boundary. This is not part of the supported API: application code should use
 * {@link RootTraceApm#log(String, String)} or attach an appender.
 */
public final class RootTraceLogBridge {

    private RootTraceLogBridge() {
    }

    /**
     * Buffers one log record. Never throws; a not-yet-initialized wrapper
     * drops it with the usual one-time warning.
     */
    public static void record(String level, String message, String logger, Instant timestamp,
                              Map<String, ?> attrs) {
        RootTraceApm.recordLogEvent(level, message, logger, timestamp, attrs);
    }
}
