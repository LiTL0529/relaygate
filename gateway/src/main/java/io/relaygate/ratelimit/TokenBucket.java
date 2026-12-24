package io.relaygate.ratelimit;

/** A per-minute token bucket with continuous refill. Not thread-safe; callers synchronize. */
final class TokenBucket {
    private final double capacity;
    private final double ratePerMilli;
    private double tokens;
    private long last;

    TokenBucket(long perMinute, long now) {
        this.capacity = perMinute;
        this.ratePerMilli = perMinute / 60_000.0;
        this.tokens = perMinute;
        this.last = now;
    }

    private void refill(long now) {
        if (now > last) {
            tokens = Math.min(capacity, tokens + (now - last) * ratePerMilli);
            last = now;
        }
    }

    /** 0 when {@code n} tokens are available now, otherwise how long until they will be. */
    long waitMillis(double n, long now) {
        refill(now);
        double need = Math.min(n, capacity);
        return tokens >= need ? 0 : (long) Math.ceil((need - tokens) / ratePerMilli);
    }

    void take(double n) {
        tokens -= Math.min(n, capacity);
    }

    /** Positive delta charges more (balance may go negative: debt is repaid by refill), negative refunds. */
    void adjust(double delta, long now) {
        refill(now);
        tokens = Math.min(capacity, tokens - delta);
    }

    double available(long now) {
        refill(now);
        return tokens;
    }

    long capacity() {
        return (long) capacity;
    }
}
