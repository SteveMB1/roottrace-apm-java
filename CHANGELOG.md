# Changelog

## 0.4.1 (2026-07-31)

- **Security signals.** `SecuritySinks.report(kind, target)` records that
  instrumented code reached a call site an attacker needs, and
  `SecuritySinks.wrap(ProcessBuilder)` covers the common case in one call.
  Reports buffer with everything else and post to `/apm/security-events` on the
  existing flush.
  - **The report carries the request that caused it.** Made inside a
    transaction, it arrives with trace id, endpoint, and method; the client
    address is resolved server-side from the connection rather than trusted
    from a process that may already be compromised.
  - **The fact, never the payload.** `wrap` records the executable and nothing
    else — an attacker's argv *is* the exfiltration.
  - **Explicit, unlike Python and Node.** Those runtimes let a library replace
    `subprocess.Popen` on the module object. Intercepting `ProcessBuilder`
    needs a `-javaagent` and bytecode instrumentation at class load, and this
    artifact is a dependency, not an agent.
  - Capped at 100 events between flushes and dropped rather than retried;
    `report` never throws.
- `Transaction.httpContext()` returns a copy of the request context, so a
  caller cannot mutate a live transaction's map from another thread.

## 0.4.0 (2026-07-30)

- **Continuous profiling**, off until enabled from the RootTrace UI. The
  flusher polls `GET /api/apm/config` on its scheduled tick and starts nothing
  on its own, so turning it off during the incident it is causing is a toggle
  rather than a redeploy. Deliberately not on the path `RootTraceApm.flush()`
  takes: a caller asking to flush wants its buffered metrics sent, not a
  second connection opened to the control plane.
  - **Wall-clock, across every thread, and labelled as such.** A daemon thread
    reads `Thread.getAllStackTraces()` at the configured rate. The JDK's
    CPU-accurate mechanism is JFR's `jdk.ExecutionSample`, but consuming it
    in-process needs `RecordingStream` from JDK 14 and this artifact targets
    11. Nothing here calls the result CPU time.
  - **Samples are weighted by the period actually achieved.**
    `getAllStackTraces` needs a safepoint a loaded JVM will not reach on time;
    at the nominal period every duration would be understated by exactly the
    fraction of ticks that were missed.
  - **Fails closed**, and clamps every bound independently of the server
    (10–200Hz among others), so a compromised or spoofed control plane cannot
    spin a sampling loop inside the process.
  - Overhead is measured and reported on each upload, including the sampling
    itself, since the sampler is a thread this SDK owns.
  - Frames are `Class.method`, deliberately without line numbers, so a method
    that got slower reads as the same method across a deploy.
- A small JSON **reader** alongside the existing writer, for the one response
  this SDK parses. Pulling in a JSON library for it would have broken the
  no-dependencies promise the rest of the wrapper keeps.

- Log shipping. `RootTraceApm.log(level, message, attrs, logger)` buffers
  application logs (cap 500, drop-oldest) and posts them to
  `<api_url>/logs/ingest` on the existing flush cadence, with the same
  collector token and the active transaction's `trace_id` attached. Java joins
  Python and Node.js here; PROTOCOL.md previously advertised this for Java
  before it existed.
- `io.roottrace.apm.logback.RootTraceAppender`: a Logback appender, so an
  existing application ships logs without touching a call site. MDC entries
  become structured `attrs`; an attached exception contributes its type and
  message (not its stack — that is `captureException`'s job). Logback is
  optional and provided, like the servlet and MongoDB integrations.
- Attribute keys matching password/token/api_key/authorization/cookie/session
  and friends are redacted in-process before a record is buffered.
- Attribute keys containing "." are rewritten with "_", since Mongo field names
  cannot contain a dot: the logs API drops such keys while still accepting the
  record, so a dotted MDC key would otherwise disappear with no error.
- Logs flush to their own endpoint with their own rate-limit backoff, so a
  throttled log stream cannot pause metric flushes.
- `RootTraceApm.logsUrl()` exposes the resolved log target, alongside
  `ingestUrl()`.

## 0.3.0 (2026-07-15)

- Latency histograms: timer metrics and transaction groups ship an optional
  `buckets` field — stringified bucket index mapped to count, using the
  fixed-layout log2 bucketing shared by every wrapper
  (`min(127, max(0, floor(log2(max(d_ms, 0.001)) * 4) + 40))`) — so the
  server can compute percentiles. Buckets accumulate between flushes
  alongside count/sum/min/max and merge back after a failed flush like the
  other aggregates.
- `RootTraceFilter` (`io.roottrace.apm.servlet`): a `jakarta.servlet.Filter`
  that auto-instruments any servlet container, Spring Boot included. Each
  request runs in a transaction of type `request` named
  `"<METHOD> <path with id-shaped segments collapsed to :id>"`, joins the
  caller's trace via the inbound `traceparent` header, carries the request
  context (method, path with query string, status code, client IP from the
  first `X-Forwarded-For` hop, remote IP, user agent), and is marked failed
  on a 5xx status or an exception (rethrown unchanged). The servlet API
  dependency is optional and provided; the shipped jar stays dependency-free.
- Process metrics with `runtimeMetrics` enabled: `process.cpu.percent`
  (via `com.sun.management.OperatingSystemMXBean`, skipped silently on JVMs
  without the extension) and `process.memory.rss_bytes` (from
  `/proc/self/status`, Linux only; omitted elsewhere).
- `ROOTTRACE_APM_SERVICE_VERSION` environment fallback for
  `serviceVersion(...)`, so deploy pipelines can report versions (deploy
  markers, regression detection) without code changes.

## 0.2.0 (2026-07-11)

- Database spans with one-line integrations (Java offers no safe way to
  patch drivers from a library, so these plug into each driver's own
  extension point):
  - `RootTraceDataSource` wraps any JDBC `DataSource`; every statement
    executed through it records a db span named by operation and
    best-effort table ("SELECT users"), never the statement text.
    Pure JDK, works with any driver.
  - `RootTraceMongoCommandListener` registers via
    `MongoClientSettings.builder().addCommandListener(...)` and records
    a span per command ("find app.users"). The MongoDB driver dependency
    is optional and provided; the shipped jar stays dependency-free.

- Kubernetes context reporting: `deployment(...)`/`namespace(...)` builder
  methods with `ROOTTRACE_APM_DEPLOYMENT`/`ROOTTRACE_APM_NAMESPACE` fallbacks,
  plus in-cluster auto-detection from the pod name and the mounted
  serviceaccount namespace.
- Request context on trace samples: `Transaction.setHttp(method, path,
  statusCode, clientIp, remoteIp, userAgent)` attaches the origin of a
  request (client IP, user agent, real path, status code) to sampled
  transactions for the dashboard's trace view.
