package io.roottrace.apm.logback;

import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.IThrowableProxy;
import ch.qos.logback.core.AppenderBase;
import io.roottrace.apm.RootTraceLogBridge;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Logback appender that ships log events to RootTrace, correlated to the
 * active transaction's trace.
 *
 * <p>Attach it in {@code logback.xml}:
 *
 * <pre>{@code
 * <appender name="ROOTTRACE" class="io.roottrace.apm.logback.RootTraceAppender"/>
 * <root level="INFO">
 *   <appender-ref ref="ROOTTRACE"/>
 * </root>
 * }</pre>
 *
 * <p>Or in code: {@code new RootTraceAppender().start()} attached to the root
 * logger. It is safe to attach before {@code RootTraceApm.init(...)}: events
 * arriving first are dropped with the usual not-initialized warning rather
 * than buffered against a service name that does not exist yet.
 *
 * <p>MDC entries ride along as structured attributes, which is what makes
 * existing MDC-based request context queryable in RootTrace without touching
 * a single log call site.
 *
 * <p>Logback is an optional, provided dependency: this class only loads in
 * applications that already ship it, and the RootTrace jar stays dependency
 * free for everyone else.
 */
public class RootTraceAppender extends AppenderBase<ILoggingEvent> {

    /**
     * Logback's own category prefix and ours. Appending our own diagnostics
     * would be a feedback loop: a failed log flush logs a warning, which
     * becomes a record, which fails to flush.
     */
    private static final String SELF_LOGGER_PREFIX = "io.roottrace.apm";

    @Override
    protected void append(ILoggingEvent event) {
        try {
            if (event == null) {
                return;
            }
            String loggerName = event.getLoggerName();
            if (loggerName != null && loggerName.startsWith(SELF_LOGGER_PREFIX)) {
                return;
            }
            Map<String, Object> attrs = new LinkedHashMap<>();
            Map<String, String> mdc = event.getMDCPropertyMap();
            if (mdc != null) {
                attrs.putAll(mdc);
            }
            // The exception's type and message, not the stack: stacks belong to
            // the error grouper (captureException), which fingerprints and
            // dedupes them. Repeating a full stack on every log line would
            // blow the 8KB message cap and the attr caps for no gain.
            //
            // Underscores, not dots: Mongo field names cannot contain ".", so
            // the logs API drops such keys while still accepting the record --
            // exception.type would have shipped and silently disappeared.
            IThrowableProxy thrown = event.getThrowableProxy();
            if (thrown != null) {
                attrs.put("exception_type", thrown.getClassName());
                attrs.put("exception_message", thrown.getMessage());
            }
            RootTraceLogBridge.record(
                    event.getLevel() == null ? null : event.getLevel().toString(),
                    event.getFormattedMessage(),
                    loggerName,
                    Instant.ofEpochMilli(event.getTimeStamp()),
                    attrs);
        } catch (RuntimeException e) {
            // An appender that throws takes the caller's log call with it.
            addWarn("RootTrace appender dropped a log event", e);
        }
    }
}
