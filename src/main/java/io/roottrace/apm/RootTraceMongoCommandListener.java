package io.roottrace.apm;

import com.mongodb.event.CommandFailedEvent;
import com.mongodb.event.CommandListener;
import com.mongodb.event.CommandStartedEvent;
import com.mongodb.event.CommandSucceededEvent;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.logging.Logger;
import org.bson.BsonValue;

/**
 * Records a db span for every MongoDB command on the active transaction.
 * Register it once when building the client — the only integration point the
 * driver offers a library without a bytecode agent:
 *
 * <pre>{@code
 * MongoClientSettings settings = MongoClientSettings.builder()
 *         .applyConnectionString(new ConnectionString(uri))
 *         .addCommandListener(new RootTraceMongoCommandListener())
 *         .build();
 * }</pre>
 *
 * Spans are named by command and namespace ("find app.users"), never by
 * query contents. The synchronous driver fires events on the calling thread,
 * where the active transaction lives; with the async/reactive driver the
 * transaction is not visible and commands are skipped. Compiles against the
 * driver's event API; the dependency is optional and provided, so the agent
 * jar stays dependency-free unless the app already ships the driver.
 */
public final class RootTraceMongoCommandListener implements CommandListener {

    private static final Logger log = Logger.getLogger("io.roottrace.apm");

    // Handshake, heartbeat, and auth traffic is driver bookkeeping, not
    // application work; it would drown real commands in the waterfall.
    private static final Set<String> SKIP = Set.of(
            "hello", "isMaster", "ismaster", "ping", "endSessions", "saslStart",
            "saslContinue", "authenticate", "buildInfo", "getnonce");

    private static final int MAX_PENDING = 2048;

    // requestId -> "db.collection", so succeeded/failed can name the span.
    // Commands can fail without a completion event, so the map is cleared
    // at a cap rather than trusted to drain.
    private final Map<Integer, String> pending = new ConcurrentHashMap<>();

    @Override
    public void commandStarted(CommandStartedEvent event) {
        try {
            if (SKIP.contains(event.getCommandName())) {
                return;
            }
            if (pending.size() > MAX_PENDING) {
                pending.clear();
            }
            String scope = event.getDatabaseName();
            BsonValue target = event.getCommand() != null
                    ? event.getCommand().get(event.getCommandName()) : null;
            if (target != null && target.isString()) {
                scope = scope + "." + target.asString().getValue();
            }
            pending.put(event.getRequestId(), scope);
        } catch (RuntimeException e) {
            log.fine(() -> "RootTrace APM mongodb listener failed: " + e);
        }
    }

    @Override
    public void commandSucceeded(CommandSucceededEvent event) {
        record(event.getCommandName(), event.getRequestId(),
                event.getElapsedTime(TimeUnit.NANOSECONDS));
    }

    @Override
    public void commandFailed(CommandFailedEvent event) {
        record(event.getCommandName(), event.getRequestId(),
                event.getElapsedTime(TimeUnit.NANOSECONDS));
    }

    private void record(String commandName, int requestId, long elapsedNanos) {
        try {
            String scope = pending.remove(requestId);
            if (SKIP.contains(commandName)) {
                return;
            }
            Transaction tx = Transaction.current();
            if (tx == null) {
                return; // no transaction on this thread (async driver, background work)
            }
            double durationMs = elapsedNanos / 1_000_000.0;
            double endOffsetMs = tx.offsetMs(System.nanoTime());
            String name = scope == null ? commandName : commandName + " " + scope;
            tx.addSpan(name, "db", "mongodb",
                    Math.max(0.0, endOffsetMs - durationMs), durationMs);
        } catch (RuntimeException e) {
            log.fine(() -> "RootTrace APM mongodb listener failed: " + e);
        }
    }
}
