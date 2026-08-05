package io.roottrace.apm;

import java.io.PrintWriter;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Statement;
import java.util.logging.Logger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.sql.DataSource;

/**
 * Wraps any {@link DataSource} so every statement executed through it records
 * a db span on the active transaction — the one JDBC integration point most
 * frameworks let you swap in one line:
 *
 * <pre>{@code
 * DataSource ds = new RootTraceDataSource(realDataSource, "postgresql");
 * }</pre>
 *
 * Spans are named by operation and best-effort table ("SELECT users"), never
 * by the statement text. Without an active transaction, or before init, the
 * wrapper is pass-through. Uses only the JDK; works with any driver.
 */
public final class RootTraceDataSource implements DataSource {

    private static final Logger log = Logger.getLogger("io.roottrace.apm");
    private static final Pattern TABLE = Pattern.compile(
            "\\b(?:from|into|update|join)\\s+([A-Za-z0-9_.\"`]+)", Pattern.CASE_INSENSITIVE);

    private final DataSource delegate;
    private final String subtype;

    public RootTraceDataSource(DataSource delegate, String subtype) {
        if (delegate == null) {
            throw new IllegalArgumentException("RootTraceDataSource needs a delegate DataSource");
        }
        this.delegate = delegate;
        this.subtype = subtype == null || subtype.isBlank() ? "sql" : subtype;
    }

    /** Subtype defaults to "sql"; pass the dialect ("postgresql", "mysql") to label spans. */
    public RootTraceDataSource(DataSource delegate) {
        this(delegate, null);
    }

    // "SELECT users" / "INSERT orders": operation plus a best-effort table
    // name, never the statement itself (parameters may be inlined).
    static String sqlSpanName(String sql) {
        String text = sql == null ? "" : sql.trim();
        if (text.isEmpty()) {
            return "SQL";
        }
        int space = text.indexOf(' ');
        String op = (space < 0 ? text : text.substring(0, space)).toUpperCase();
        if (op.length() > 20) {
            op = op.substring(0, 20);
        }
        Matcher matcher = TABLE.matcher(text);
        return matcher.find() ? op + " " + matcher.group(1) : op;
    }

    @Override
    public Connection getConnection() throws SQLException {
        return wrapConnection(delegate.getConnection());
    }

    @Override
    public Connection getConnection(String username, String password) throws SQLException {
        return wrapConnection(delegate.getConnection(username, password));
    }

    private Connection wrapConnection(Connection connection) {
        return (Connection) Proxy.newProxyInstance(
                RootTraceDataSource.class.getClassLoader(),
                new Class<?>[] {Connection.class},
                new ConnectionHandler(connection));
    }

    private final class ConnectionHandler implements InvocationHandler {
        private final Connection connection;

        ConnectionHandler(Connection connection) {
            this.connection = connection;
        }

        @Override
        public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
            Object result;
            try {
                result = method.invoke(connection, args);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
            String name = method.getName();
            if (result instanceof Statement
                    && (name.equals("createStatement") || name.equals("prepareStatement")
                        || name.equals("prepareCall"))) {
                String sql = args != null && args.length > 0 && args[0] instanceof String
                        ? (String) args[0] : null;
                return wrapStatement((Statement) result, sql);
            }
            return result;
        }
    }

    private Statement wrapStatement(Statement statement, String preparedSql) {
        Class<?> iface = statement instanceof CallableStatement ? CallableStatement.class
                : statement instanceof PreparedStatement ? PreparedStatement.class
                : Statement.class;
        return (Statement) Proxy.newProxyInstance(
                RootTraceDataSource.class.getClassLoader(),
                new Class<?>[] {iface},
                new StatementHandler(statement, preparedSql));
    }

    private final class StatementHandler implements InvocationHandler {
        private final Statement statement;
        private final String preparedSql;

        StatementHandler(Statement statement, String preparedSql) {
            this.statement = statement;
            this.preparedSql = preparedSql;
        }

        @Override
        public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
            if (!method.getName().startsWith("execute")) {
                try {
                    return method.invoke(statement, args);
                } catch (InvocationTargetException e) {
                    throw e.getCause();
                }
            }
            Transaction tx = Transaction.current();
            Span span = null;
            if (tx != null) {
                try {
                    String sql = preparedSql != null ? preparedSql
                            : args != null && args.length > 0 && args[0] instanceof String
                                    ? (String) args[0] : null;
                    span = tx.startSpan(sqlSpanName(sql), "db", subtype);
                } catch (RuntimeException e) {
                    log.fine(() -> "RootTrace APM could not start a db span: " + e);
                }
            }
            try {
                return method.invoke(statement, args);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            } finally {
                if (span != null) {
                    span.close();
                }
            }
        }
    }

    // --- plain delegation below ---

    @Override
    public PrintWriter getLogWriter() throws SQLException {
        return delegate.getLogWriter();
    }

    @Override
    public void setLogWriter(PrintWriter out) throws SQLException {
        delegate.setLogWriter(out);
    }

    @Override
    public void setLoginTimeout(int seconds) throws SQLException {
        delegate.setLoginTimeout(seconds);
    }

    @Override
    public int getLoginTimeout() throws SQLException {
        return delegate.getLoginTimeout();
    }

    @Override
    public java.util.logging.Logger getParentLogger() throws SQLFeatureNotSupportedException {
        return delegate.getParentLogger();
    }

    @Override
    public <T> T unwrap(Class<T> iface) throws SQLException {
        if (iface.isInstance(this)) {
            return iface.cast(this);
        }
        return delegate.unwrap(iface);
    }

    @Override
    public boolean isWrapperFor(Class<?> iface) throws SQLException {
        return iface.isInstance(this) || delegate.isWrapperFor(iface);
    }
}
