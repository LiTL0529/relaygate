package io.relaygate.ratelimit;

/** Per-tenant limits. 0 means unlimited. */
public record Limits(long tpm, long rpm) {
    public boolean unlimited() {
        return tpm <= 0 && rpm <= 0;
    }
}
