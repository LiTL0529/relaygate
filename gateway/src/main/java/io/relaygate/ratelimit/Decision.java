package io.relaygate.ratelimit;

public record Decision(boolean allowed, long retryAfterMillis) {
    public static final Decision ALLOWED = new Decision(true, 0);

    public static Decision rejected(long retryAfterMillis) {
        return new Decision(false, Math.max(1, retryAfterMillis));
    }
}
