package io.roottrace.apm;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * What the server says this process should do about profiling, clamped.
 *
 * <p>Every bound here is enforced on the server too. Duplicating them is
 * deliberate: trusting the server to bound what it sends would turn a
 * compromised or spoofed control plane into an application-level denial of
 * service inside every process running this SDK, since these values become a
 * sampling loop. It costs a few lines, so there is no argument for leaving it
 * out.
 */
final class ProfileSettings {

    static final int MIN_SAMPLE_RATE_HZ = 10;
    static final int MAX_SAMPLE_RATE_HZ = 200;
    static final int MIN_UPLOAD_INTERVAL_SECONDS = 15;
    static final int MAX_UPLOAD_INTERVAL_SECONDS = 900;

    private final boolean enabled;
    private final int sampleRateHz;
    private final int uploadIntervalSeconds;

    private ProfileSettings(boolean enabled, int sampleRateHz, int uploadIntervalSeconds) {
        this.enabled = enabled;
        this.sampleRateHz = sampleRateHz;
        this.uploadIntervalSeconds = uploadIntervalSeconds;
    }

    /** Profiling off, which is what an unreachable or unreadable config means. */
    static ProfileSettings off() {
        return new ProfileSettings(false, 100, 60);
    }

    /**
     * Clamps a decoded config response.
     *
     * <p>Clamps rather than rejects: these values reach a running process and
     * the failure mode of refusing is an SDK that cannot start. A value out of
     * range is a bug on the write path; the read path's job is to stay safe
     * regardless.
     */
    static ProfileSettings clamp(Map<String, Object> raw) {
        if (raw == null) {
            return off();
        }
        Object enabledValue = raw.get("profiling_enabled");
        boolean enabled = enabledValue instanceof Boolean && (Boolean) enabledValue;
        return new ProfileSettings(
                enabled,
                clampInt(raw.get("sample_rate_hz"), 100, MIN_SAMPLE_RATE_HZ, MAX_SAMPLE_RATE_HZ),
                clampInt(raw.get("upload_interval_seconds"), 60,
                        MIN_UPLOAD_INTERVAL_SECONDS, MAX_UPLOAD_INTERVAL_SECONDS));
    }

    private static int clampInt(Object value, int fallback, int low, int high) {
        int number = fallback;
        if (value instanceof Number) {
            number = ((Number) value).intValue();
        } else if (value instanceof String) {
            try {
                number = Integer.parseInt(((String) value).trim());
            } catch (NumberFormatException e) {
                number = fallback;
            }
        }
        return Math.max(low, Math.min(high, number));
    }

    boolean enabled() {
        return enabled;
    }

    int sampleRateHz() {
        return sampleRateHz;
    }

    int uploadIntervalSeconds() {
        return uploadIntervalSeconds;
    }

    /** True when the sampler would have to be restarted to honour {@code other}. */
    boolean differsFrom(ProfileSettings other) {
        return other == null
                || enabled != other.enabled
                || sampleRateHz != other.sampleRateHz
                || uploadIntervalSeconds != other.uploadIntervalSeconds;
    }

    @Override
    public String toString() {
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("profiling_enabled", enabled);
        fields.put("sample_rate_hz", sampleRateHz);
        fields.put("upload_interval_seconds", uploadIntervalSeconds);
        return fields.toString();
    }
}
