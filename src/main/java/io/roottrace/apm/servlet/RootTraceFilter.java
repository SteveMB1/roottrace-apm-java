package io.roottrace.apm.servlet;

import io.roottrace.apm.RootTraceApm;
import io.roottrace.apm.Transaction;

import jakarta.servlet.Filter;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletRequest;
import jakarta.servlet.ServletResponse;
import jakarta.servlet.annotation.WebFilter;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

import java.io.IOException;
import java.util.Locale;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.regex.Pattern;

/**
 * Auto-instruments any jakarta servlet container (Spring Boot included):
 * each request runs inside a transaction named
 * {@code "<METHOD> <path with id-shaped segments collapsed to :id>"} of type
 * "request", joining the caller's trace when the request carries a W3C
 * {@code traceparent} header. The transaction ships the request context
 * (method, real path with query string, status code, client and remote IP,
 * user agent) and is marked failed on a 5xx status or an exception — which
 * is rethrown unchanged. Like the rest of the wrapper, instrumentation
 * failures never break the request.
 *
 * <p>Spring Boot: register it as a bean —
 * {@code @Bean FilterRegistrationBean<RootTraceFilter> rootTraceFilter()
 * { return new FilterRegistrationBean<>(new RootTraceFilter()); }} — or scan
 * this class's {@code @WebFilter} annotation with
 * {@code @ServletComponentScan(basePackageClasses = RootTraceFilter.class)}.
 * Plain containers pick the annotation up from any war that bundles the jar;
 * web.xml registration works as usual.
 *
 * <p>The transaction closes when the filter chain returns, so for
 * asynchronous requests ({@code startAsync}) it covers only the initial
 * dispatch, not the async completion.
 */
@WebFilter(urlPatterns = "/*", asyncSupported = true)
public final class RootTraceFilter implements Filter {

    private static final Logger log = Logger.getLogger("io.roottrace.apm");

    // Numeric, UUID-shaped, or long-hex (>=16 chars: Mongo ObjectIds, hashes)
    // path segments become ":id" in transaction names, matching the other
    // wrappers, so "/users/42" and "/users/7" group as one endpoint.
    private static final Pattern ID_SEGMENT = Pattern.compile(
            "^(?:\\d+|[0-9a-fA-F]{16,}"
                    + "|[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}"
                    + "-[0-9a-fA-F]{12})$");

    @Override
    public void doFilter(ServletRequest request, ServletResponse response, FilterChain chain)
            throws IOException, ServletException {
        if (!(request instanceof HttpServletRequest)
                || !(response instanceof HttpServletResponse)) {
            chain.doFilter(request, response);
            return;
        }
        Transaction transaction = startTransaction((HttpServletRequest) request);
        boolean errored = false;
        try {
            chain.doFilter(request, response);
        } catch (Throwable e) {
            errored = true;
            if (transaction != null) {
                // Marks the transaction failed and records the error.
                transaction.captureException(e);
            }
            throw e; // precise rethrow: IOException, ServletException or unchecked
        } finally {
            finish(transaction, (HttpServletResponse) response, errored);
        }
    }

    /** Starts the request transaction with its http context, or null on failure. */
    private static Transaction startTransaction(HttpServletRequest request) {
        try {
            String method = request.getMethod() == null ? "GET"
                    : request.getMethod().toUpperCase(Locale.ROOT);
            Transaction transaction = RootTraceApm.startTransaction(
                    method + " " + normalizePath(request.getRequestURI()),
                    "request", request.getHeader("traceparent"));
            // clientIp is the first X-Forwarded-For hop — the caller's claim
            // of the origin, spoofable by whoever sent the request. remoteIp
            // is always the socket peer, so the one address the kernel
            // vouches for survives whatever the header says.
            String remoteIp = request.getRemoteAddr();
            String clientIp = firstForwardedHop(request.getHeader("X-Forwarded-For"));
            String path = request.getRequestURI();
            String query = request.getQueryString();
            transaction.setHttp(method,
                    query == null || query.isEmpty() ? path : path + "?" + query,
                    null, clientIp != null ? clientIp : remoteIp, remoteIp,
                    request.getHeader("User-Agent"));
            return transaction;
        } catch (RuntimeException e) {
            log.log(Level.WARNING, "RootTrace APM failed to start a request transaction", e);
            return null;
        }
    }

    /** Records the status, marks 5xx responses failed and closes the transaction. */
    private static void finish(Transaction transaction, HttpServletResponse response,
                               boolean errored) {
        if (transaction == null) {
            return;
        }
        try {
            if (!errored) {
                // On the exception path the response still holds the status
                // from before the throw; the container decides the real one
                // after the rethrow, so it is left unset.
                int status = response.getStatus();
                transaction.setHttp(null, null, status, null, null, null);
                if (status >= 500) {
                    transaction.setOutcome("failed");
                }
            }
        } catch (RuntimeException e) {
            log.log(Level.WARNING, "RootTrace APM failed to finish a request transaction", e);
        } finally {
            transaction.close();
        }
    }

    /** Collapses id-shaped path segments so URIs group into one transaction name. */
    static String normalizePath(String path) {
        if (path == null || path.isEmpty()) {
            return "/";
        }
        String[] segments = path.split("/", -1);
        StringBuilder sb = new StringBuilder(path.length());
        for (int i = 0; i < segments.length; i++) {
            if (i > 0) {
                sb.append('/');
            }
            sb.append(ID_SEGMENT.matcher(segments[i]).matches() ? ":id" : segments[i]);
        }
        return sb.toString();
    }

    /** The first X-Forwarded-For hop, or null when absent or blank. */
    private static String firstForwardedHop(String forwarded) {
        if (forwarded == null) {
            return null;
        }
        int comma = forwarded.indexOf(',');
        String first = (comma < 0 ? forwarded : forwarded.substring(0, comma)).trim();
        return first.isEmpty() ? null : first;
    }
}
