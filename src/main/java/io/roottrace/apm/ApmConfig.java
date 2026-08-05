package io.roottrace.apm;

import java.util.logging.Logger;

/**
 * Immutable wrapper configuration. Builder values take precedence over the
 * ROOTTRACE_* environment variables described in apm/PROTOCOL.md.
 */
public final class ApmConfig {

    static final String DEFAULT_API_URL = "https://api.roottrace.io/api";
    static final int DEFAULT_INTERVAL_SECONDS = 30;
    static final int MIN_INTERVAL_SECONDS = 5;
    static final int MAX_INTERVAL_SECONDS = 3600;
    static final int MAX_SERVICE_LENGTH = 160;
    static final int MAX_SERVICE_VERSION_LENGTH = 64;
    static final int MAX_K8S_NAME_LENGTH = 253; // DNS-1123 cap (PROTOCOL.md)

    private static final Logger log = Logger.getLogger("io.roottrace.apm");

    private final String service;
    private final String serviceVersion; // nullable
    private final String token;
    private final String apiUrl;
    private final int intervalSeconds;
    private final boolean runtimeMetrics;
    private final String deployment; // nullable
    private final String namespace; // nullable

    private ApmConfig(String service, String serviceVersion, String token, String apiUrl,
                      int intervalSeconds, boolean runtimeMetrics, String deployment,
                      String namespace) {
        this.service = service;
        this.serviceVersion = serviceVersion;
        this.token = token;
        this.apiUrl = apiUrl;
        this.intervalSeconds = intervalSeconds;
        this.runtimeMetrics = runtimeMetrics;
        this.deployment = deployment;
        this.namespace = namespace;
    }

    public static Builder builder() {
        return new Builder();
    }

    public String service() {
        return service;
    }

    /** Deployed version of the app, or null when not configured. */
    public String serviceVersion() {
        return serviceVersion;
    }

    public String token() {
        return token;
    }

    public String apiUrl() {
        return apiUrl;
    }

    public int intervalSeconds() {
        return intervalSeconds;
    }

    public boolean runtimeMetrics() {
        return runtimeMetrics;
    }

    /** Explicitly configured Kubernetes Deployment name, or null. */
    public String deployment() {
        return deployment;
    }

    /** Explicitly configured Kubernetes namespace, or null. */
    public String namespace() {
        return namespace;
    }

    public static final class Builder {
        private String service;
        private String serviceVersion;
        private String token;
        private String apiUrl;
        private Integer intervalSeconds;
        private boolean runtimeMetrics = true;
        private String deployment;
        private String namespace;

        private Builder() {
        }

        public Builder service(String service) {
            this.service = service;
            return this;
        }

        public Builder serviceVersion(String serviceVersion) {
            this.serviceVersion = serviceVersion;
            return this;
        }

        public Builder token(String token) {
            this.token = token;
            return this;
        }

        public Builder apiUrl(String apiUrl) {
            this.apiUrl = apiUrl;
            return this;
        }

        public Builder intervalSeconds(int intervalSeconds) {
            this.intervalSeconds = intervalSeconds;
            return this;
        }

        public Builder runtimeMetrics(boolean runtimeMetrics) {
            this.runtimeMetrics = runtimeMetrics;
            return this;
        }

        /** Kubernetes Deployment name; overrides in-cluster auto-detection. */
        public Builder deployment(String deployment) {
            this.deployment = deployment;
            return this;
        }

        /** Kubernetes namespace; overrides in-cluster auto-detection. */
        public Builder namespace(String namespace) {
            this.namespace = namespace;
            return this;
        }

        public ApmConfig build() {
            String service = firstNonBlank(this.service, System.getenv("ROOTTRACE_APM_SERVICE"));
            if (service == null) {
                throw new IllegalStateException(
                        "RootTrace APM needs a service name: call service(...) on the builder"
                                + " or set ROOTTRACE_APM_SERVICE");
            }
            if (service.length() > MAX_SERVICE_LENGTH) {
                log.warning("RootTrace APM service names are limited to " + MAX_SERVICE_LENGTH
                        + " chars; truncating");
                service = service.substring(0, MAX_SERVICE_LENGTH);
            }
            String token = firstNonBlank(this.token, System.getenv("ROOTTRACE_APM_TOKEN"),
                    System.getenv("ROOTTRACE_COLLECTOR_TOKEN"));
            if (token == null) {
                throw new IllegalStateException(
                        "RootTrace APM needs a collector token: call token(...) on the builder"
                                + " or set ROOTTRACE_APM_TOKEN (or ROOTTRACE_COLLECTOR_TOKEN)");
            }
            String apiUrl = firstNonBlank(this.apiUrl, System.getenv("ROOTTRACE_API_URL"),
                    DEFAULT_API_URL);
            String serviceVersion = firstNonBlank(this.serviceVersion,
                    System.getenv("ROOTTRACE_APM_SERVICE_VERSION"));
            if (serviceVersion != null && serviceVersion.length() > MAX_SERVICE_VERSION_LENGTH) {
                log.warning("RootTrace APM service versions are limited to "
                        + MAX_SERVICE_VERSION_LENGTH + " chars; truncating");
                serviceVersion = serviceVersion.substring(0, MAX_SERVICE_VERSION_LENGTH);
            }
            int interval = this.intervalSeconds != null ? this.intervalSeconds : envInterval();
            if (interval < MIN_INTERVAL_SECONDS) {
                log.warning("RootTrace APM flush interval " + interval
                        + "s is below the minimum; using " + MIN_INTERVAL_SECONDS + "s");
                interval = MIN_INTERVAL_SECONDS;
            } else if (interval > MAX_INTERVAL_SECONDS) {
                log.warning("RootTrace APM flush interval " + interval
                        + "s is above the maximum; using " + MAX_INTERVAL_SECONDS + "s");
                interval = MAX_INTERVAL_SECONDS;
            }
            String deployment = sanitizeKubernetesName(firstNonBlank(this.deployment,
                    System.getenv("ROOTTRACE_APM_DEPLOYMENT")), "deployment");
            String namespace = sanitizeKubernetesName(firstNonBlank(this.namespace,
                    System.getenv("ROOTTRACE_APM_NAMESPACE")), "namespace");
            return new ApmConfig(service, serviceVersion, token, apiUrl, interval,
                    runtimeMetrics, deployment, namespace);
        }

        /** Trims and truncates one Kubernetes name; null stays null. */
        private static String sanitizeKubernetesName(String value, String label) {
            if (value == null) {
                return null;
            }
            String trimmed = value.trim();
            if (trimmed.isEmpty()) {
                return null;
            }
            if (trimmed.length() > MAX_K8S_NAME_LENGTH) {
                log.warning("RootTrace APM kubernetes " + label + " names are limited to "
                        + MAX_K8S_NAME_LENGTH + " chars; truncating");
                trimmed = trimmed.substring(0, MAX_K8S_NAME_LENGTH);
            }
            return trimmed;
        }

        private static int envInterval() {
            String raw = System.getenv("ROOTTRACE_APM_INTERVAL_SECONDS");
            if (raw == null || raw.isBlank()) {
                return DEFAULT_INTERVAL_SECONDS;
            }
            try {
                return Integer.parseInt(raw.trim());
            } catch (NumberFormatException e) {
                log.warning("Ignoring unparseable ROOTTRACE_APM_INTERVAL_SECONDS=\"" + raw
                        + "\"; using " + DEFAULT_INTERVAL_SECONDS + "s");
                return DEFAULT_INTERVAL_SECONDS;
            }
        }

        private static String firstNonBlank(String... values) {
            for (String value : values) {
                if (value != null && !value.isBlank()) {
                    return value;
                }
            }
            return null;
        }
    }
}
