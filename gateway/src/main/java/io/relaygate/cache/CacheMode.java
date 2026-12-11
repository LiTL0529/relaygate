package io.relaygate.cache;

/** Per-request cache control, from the {@code X-RelayGate-Cache} header. */
public enum CacheMode {
    /** Cache only deterministic requests (temperature == 0). */
    DEFAULT,
    /** Cache regardless of temperature. */
    FORCE,
    /** Neither read nor write the cache. */
    BYPASS;

    public static CacheMode fromHeader(String v) {
        if (v == null) return DEFAULT;
        return switch (v.trim().toLowerCase()) {
            case "force", "on" -> FORCE;
            case "bypass", "off", "no-cache" -> BYPASS;
            default -> DEFAULT;
        };
    }
}
