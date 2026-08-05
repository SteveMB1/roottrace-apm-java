# RootTrace APM for Java

Zero-dependency APM wrapper for RootTrace. Aggregates counters, gauges,
timers, transactions, errors and trace samples in memory and posts one ingest
payload per flush interval from a daemon thread. Requires Java 11+.

> **Source-only preview.** This client is not published to Maven Central yet,
> so `io.roottrace:roottrace-apm` does not resolve from a remote repository.
> Build it yourself and pin the commit you built; do not add it as a remote
> dependency until a release is announced.

The wrapper lives at
[github.com/SteveMB1/roottrace-apm-java](https://github.com/SteveMB1/roottrace-apm-java),
mirrored from `apm/java` in the RootTrace monorepo. Build and install it into
your local Maven repository:

```sh
git clone https://github.com/SteveMB1/roottrace-apm-java
cd roottrace-apm-java
mvn install
```

From a RootTrace source release instead, the same thing from `apm/java`:

```sh
cd apm/java
mvn install
```

## Quickstart

```java
import io.roottrace.apm.*;

RootTraceApm.init(ApmConfig.builder()
        .service("checkout-api")
        .token("rtc_...")
        .build());

// Counter: how many times something happened.
Counter orders = RootTraceApm.counter("orders.processed");
orders.add();

// Timer: duration statistics, default unit "ms".
Timer requests = RootTraceApm.timer("http.request.duration",
        Map.of("endpoint", "/checkout"), "ms");
try (Timer.Span span = requests.start()) {
    handleRequest();
}

// Gauge: last observed value wins.
Gauge queueDepth = RootTraceApm.gauge("queue.depth");
queueDepth.set(17);
```

Instruments are safe to create and use before `init` (they no-op and log one
warning), and recording never throws into your application. A JVM shutdown
hook flushes remaining metrics on exit; call `RootTraceApm.flush()` or
`RootTraceApm.shutdown()` yourself when you need to.

### Attach a version: it unlocks deploy tracking

Give each release a version and RootTrace marks the deploy on every chart,
compares the new version against the hour before it shipped, and opens an
issue if latency or errors regressed. Without a version, none of that can
happen. Either in code (`.serviceVersion("1.4.2")` on the builder), or with
no code changes, from your deploy pipeline or Dockerfile:

```dockerfile
ARG BUILD_VERSION
ENV ROOTTRACE_APM_SERVICE_VERSION=${BUILD_VERSION}
```

built with `--build-arg BUILD_VERSION=$(git rev-parse --short HEAD)` (or a
build counter). Versions are capped at 64 characters. A build number or short
git SHA is ideal.

## Transactions, spans and errors

A transaction is one unit of work: a request being served, a job run. Spans
time the operations inside it and feed the transaction's breakdown chart and
its trace-sample waterfall.

```java
try (Transaction tx = RootTraceApm.startTransaction("GET /checkout", "request")) {
    try (Span db = tx.startSpan("SELECT orders", "db", "postgresql")) {
        loadOrders();
    }
    try {
        chargeCard();
    } catch (PaymentException e) {
        tx.captureException(e); // marks the transaction failed and records the error
        throw e;
    }
}
```

Closing the transaction records outcome `success` unless `setOutcome("failed")`
or `captureException` was called. Completed transactions aggregate per
`(name, type)` between flushes (at most 250 groups), and the two slowest per
flush are sent with their full span lists as trace samples. Handled exceptions
can be captured anywhere with:

```java
RootTraceApm.captureException(e, true); // handled; pass false for unhandled
```

Errors group by a stable fingerprint (type + culprit + top stack frames), at
most 50 distinct per flush.

Timers and transaction groups also ship a latency histogram (`buckets`)
alongside count/sum/min/max, so the server can compute percentiles. The layout
is the fixed log2 bucketing shared by every wrapper, four buckets per doubling.
Nothing to configure; histograms survive failed flushes like the other
aggregates.

Serving a request that arrived with a W3C `traceparent` header? Pass it to
`startTransaction(name, type, traceparent)` and the transaction joins the
caller's trace.

Attach request details so sampled traces show where a request came from. Pass
the origin IP as `clientIp` (the first `X-Forwarded-For` hop when behind a
proxy), the direct socket peer as `remoteIp`, and the real path with its query
string:

```java
tx.setHttp("GET", "/checkout?step=2", 200, clientIp, remoteIp, userAgent);
```

Null fields stay unset, so partial context (say, just the client IP) is fine.

Transactions are thread-bound: spans and wrapped HTTP calls attach to the
transaction started on their own thread. Closing one from another thread is
safe, but other threads never see it as active.

## Servlet auto-instrumentation

`io.roottrace.apm.servlet.RootTraceFilter` is a `jakarta.servlet.Filter` that
wraps every request in a transaction, with no per-request code needed. The
transaction is named `"<METHOD> <path>"` with numeric, UUID and long-hex
path segments collapsed to `:id` (so `/users/42` and `/users/7` group as one
endpoint), typed `request`, and joins the caller's trace when the request
carries a W3C `traceparent` header. Request context (method, real path with
query string, status code, client IP from the first `X-Forwarded-For` hop,
remote IP, user agent) ships on sampled traces, and a 5xx status or an
exception (rethrown unchanged) marks the transaction failed.

Spring Boot: register it as a bean.

```java
@Bean
public FilterRegistrationBean<RootTraceFilter> rootTraceFilter() {
    return new FilterRegistrationBean<>(new RootTraceFilter());
}
```

Or scan its `@WebFilter` annotation with
`@ServletComponentScan(basePackageClasses = RootTraceFilter.class)` on your
application class. Plain servlet containers pick the `@WebFilter("/*")`
annotation up automatically from wars that bundle the jar; `web.xml`
registration works as usual. The servlet API dependency is optional and
provided, like the MongoDB driver: the jar stays dependency-free and the
class only loads inside a servlet container. The transaction closes when the
filter chain returns, so asynchronous requests (`startAsync`) are timed to
the initial dispatch only.

## Outbound HTTP monitoring

```java
HttpClient http = RootTraceApm.wrap(HttpClient.newHttpClient());
```

The wrapped client behaves exactly like the original, and additionally records
`http.client.duration` and `http.client.requests` for every request, tagged
`{"destination": "host:port", "status": "2xx"}` (`"error"` when the request
throws). Inside a transaction each request also becomes an `http` span and
carries a `traceparent` header, so traces connect across services.

## Database monitoring

Java offers no safe way for a plain library to patch drivers, so each
integration is one line at setup instead:

```java
// Any JDBC driver: wrap the DataSource. Spans are named by operation and
// best-effort table ("SELECT users"), never the statement text.
DataSource ds = new RootTraceDataSource(realDataSource, "postgresql");

// MongoDB: register the listener when building the client.
MongoClientSettings settings = MongoClientSettings.builder()
        .applyConnectionString(new ConnectionString(uri))
        .addCommandListener(new RootTraceMongoCommandListener())
        .build();
```

Everything executed through them records a `db` span on the active
transaction ("find app.users", "SELECT users") and shows up in the span
breakdown and trace waterfalls. The MongoDB driver dependency is optional
and provided: the agent jar stays dependency-free, and the listener class
only loads in apps that already ship the driver. Events from the
synchronous driver fire on the calling thread, where the active
transaction lives; the async/reactive driver's events are skipped.

## Log shipping

Application logs ship to `<api_url>/logs/ingest` on the same flush cadence and
the same collector token as metrics, and carry the active transaction's
`trace_id`, so a log line is reachable from its trace.

With Logback, attach the appender and change no call sites:

```xml
<appender name="ROOTTRACE" class="io.roottrace.apm.logback.RootTraceAppender"/>
<root level="INFO">
  <appender-ref ref="ROOTTRACE"/>
</root>
```

MDC entries ride along as structured attributes, so existing request context
becomes queryable without touching a log statement. An attached exception
contributes `exception_type` and `exception_message`, but not its stack, which
belongs to `captureException` and its error grouping.

Attribute keys containing `.` are rewritten with `_` (`user.id` becomes
`user_id`), because Mongo field names cannot contain a dot and the logs API
drops such keys while still accepting the record, so a dotted MDC key would
otherwise vanish with no error. Keys starting with `$` are dropped for the
same reason.

Without Logback, log directly:

```java
RootTraceApm.log("warn", "payment declined");
RootTraceApm.log("error", "payment failed", Map.of("order_id", "A-91"));
```

The level is free-form and normalized server-side to debug/info/warn/error/
fatal (`warning`, `critical`, `crit`, `err` and Logback's `trace` are aliased);
an unrecognized level is rejected by the server rather than guessed at.

Both paths are opt-in: nothing is captured until you attach the appender or
call `log(...)`. Records buffer in memory (cap 500, drop-oldest) and never
block the caller: when an app logs faster than the interval drains, the recent
records are the ones kept. Logs use their own endpoint and their own
rate-limit backoff, so a throttled log stream never stalls metrics, and
logging never throws into the application.

Attribute keys that look like secrets (password, token, api_key,
authorization, cookie, session and friends) have their values replaced with
`[REDACTED]` before the record leaves the process. That is a key-name
heuristic: it catches the obvious accident of logging a token in an MDC field,
and it cannot catch a secret pasted into a message.

Logback is an optional, provided dependency: the shipped jar stays
dependency-free, and the appender class only loads in apps that already run
Logback.

## Continuous profiling

Nothing to configure here, deliberately. Profiling is turned on per service in
the RootTrace UI (**Profiling → Settings**); the flusher polls
`GET /api/apm/config` on its scheduled tick and starts nothing on its own. That
means turning profiling *off* during the incident it is causing is a toggle
rather than a redeploy. It is not on the path `RootTraceApm.flush()` takes: a
caller asking to flush wants its buffered metrics sent, not a second connection
opened to the control plane.

When enabled, a daemon thread samples `Thread.getAllStackTraces()` at the
configured rate and uploads a merged profile on the flush cadence.

**This is wall-clock time across every thread, not CPU time**, and it is
labelled `wall` everywhere it appears. The JDK's CPU-accurate mechanism is
JFR's `jdk.ExecutionSample`, but consuming it in-process needs
`jdk.jfr.consumer.RecordingStream` from JDK 14 and this artifact targets 11.
Wall clock is also frequently the better answer to "why is my request slow",
because the answer is often that it was waiting.

Three properties worth knowing:

- **Fails closed.** If the config cannot be fetched, profiling does not start.
- **Bounds are enforced here as well as on the server** (sample rate 10–200Hz
  among others), so a compromised or spoofed control plane cannot spin a
  sampling loop inside your process. Duplicated on purpose.
- **Samples are weighted by the period actually achieved.**
  `getAllStackTraces` needs a safepoint a loaded JVM will not reach on time,
  and at the nominal period every duration would be understated by exactly the
  fraction of ticks that were missed.

Measured overhead (including the sampling itself, since the sampler is a thread
this SDK owns) is reported on every upload.

## Security signals

Profiling tells you a compromise is *still running*. It cannot tell you an
exploit happened: a web shell that runs `id` finishes in five milliseconds, and
a 100Hz sampler will not land inside it. What catches that is reporting the
moment code reaches a call site an attacker needs.

```java
import io.roottrace.apm.SecuritySinks;

// The common case: report the spawn, then start it as usual.
Process p = SecuritySinks.wrap(new ProcessBuilder("/usr/bin/convert", input)).start();

// Anything else, reported directly.
SecuritySinks.report(SecuritySinks.DESERIALIZATION, "java.io.ObjectInputStream");
```

Because the report is made inside a transaction, it arrives at RootTrace with
the request that caused it: trace id, endpoint, and method. The client address
is resolved by the server from the connection, through its trusted-proxy
configuration, rather than being taken from the reporting process — which may
already be the compromised one. That is the whole traceback, on one screen:
which request, from which address, on which build.

**Why this is a method call when Python's and Node's are automatic.** Those
runtimes let a library replace `subprocess.Popen` or `child_process.spawn` on
the module object, so their SDKs detect a spawned process with no application
change. Java has no equivalent a plain library can reach: intercepting
`ProcessBuilder` needs a `-javaagent` and bytecode instrumentation at class
load. This artifact is a dependency, not an agent, and rewriting ProcessBuilder
across every application on the JVM is not a trade to make on a user's behalf.
So the call is yours, at the call sites you already know are risky.

**The fact, never the payload.** Record the executable, the format, the class.
Never the arguments, the bytes, or the request body: an attacker's argv *is*
the exfiltration, and a monitoring tool that captures it has moved the breach
rather than reported it. `wrap` records `command.get(0)` and nothing else.

Reports buffer with everything else (100 between flushes, then dropped — a
process being driven by an attacker outruns any flush interval) and post to
`/apm/security-events`. `SecuritySinks.report` never throws.

## Configuration

Builder values win over environment variables.

| Builder                 | Environment variable                                       | Default                       |
| ----------------------- | ---------------------------------------------------------- | ----------------------------- |
| `service(String)`       | `ROOTTRACE_APM_SERVICE`                                    | required                      |
| `serviceVersion(String)`| `ROOTTRACE_APM_SERVICE_VERSION`                            | none (optional, ≤64 chars)    |
| `token(String)`         | `ROOTTRACE_APM_TOKEN`, then `ROOTTRACE_COLLECTOR_TOKEN`    | required                      |
| `apiUrl(String)`        | `ROOTTRACE_API_URL`                                        | `https://api.roottrace.io/api`|
| `intervalSeconds(int)`  | `ROOTTRACE_APM_INTERVAL_SECONDS`                           | 30 (minimum 5)                |
| `runtimeMetrics(boolean)` | n/a                                                      | `true`                        |
| `deployment(String)`    | `ROOTTRACE_APM_DEPLOYMENT`                                 | auto-detected in Kubernetes (≤253 chars) |
| `namespace(String)`     | `ROOTTRACE_APM_NAMESPACE`                                  | auto-detected in Kubernetes (≤253 chars) |

Inside Kubernetes (`KUBERNETES_SERVICE_HOST` set) the wrapper reports a
`kubernetes` context (deployment, namespace, and pod), deriving the
deployment from the pod name and reading the namespace from the mounted
serviceaccount when not configured explicitly. Outside Kubernetes nothing is
reported unless `deployment(...)`/`namespace(...)` are set. The resolved
values are readable via `RootTraceApm.deployment()` and
`RootTraceApm.namespace()`.

With `runtimeMetrics` enabled the wrapper reports `jvm.memory.heap_used_bytes`,
`jvm.memory.heap_max_bytes`, `jvm.gc.collections`, `jvm.gc.time_ms`,
`jvm.threads.count`, `process.uptime_seconds`, `process.cpu.percent` and
`process.memory.rss_bytes` on every flush. The last two are best-effort:
CPU comes from `com.sun.management.OperatingSystemMXBean` and is skipped
silently on JVMs without that extension; RSS is read from `/proc/self/status`
and reported on Linux only.

The metric name `errors.count` is reserved for the server's error rollups;
user recordings under that name are dropped with a warning.

### Endpoint

Point `apiUrl` at your RootTrace server (a http(s) URL; anything else fails
fast in `init`). Payloads POST to `<apiUrl>/apm/ingest`. The resolved values
are exposed read-only for diagnostics and logging: `RootTraceApm.apiUrl()`
and `RootTraceApm.ingestUrl()`, both `null` before `init`.

> **Self-hosted:** the default is RootTrace Cloud. Set `apiUrl` (or
> `ROOTTRACE_API_URL` in the service's environment) to your own deployment's
> `/api` base so telemetry never leaves your network.

## Development

No build tooling is required; the sources must compile warning-free with:

```bash
cd apm/java
javac --release 11 -Xlint:all -Werror -cp "$PROVIDED_JARS" \
    -d /tmp/roottrace_apm-classes $(find src -name '*.java')
```

`$PROVIDED_JARS` is a colon-separated classpath holding the optional,
provided dependencies the shipped jar does not carry: `mongodb-driver-core`
and `bson` (for `RootTraceMongoCommandListener`) and `jakarta.servlet-api`
(for `RootTraceFilter`). Everything else is pure JDK.

## Wire protocol

See [../PROTOCOL.md](../PROTOCOL.md) for the ingest contract, aggregation
rules and the read API used by the dashboard.
