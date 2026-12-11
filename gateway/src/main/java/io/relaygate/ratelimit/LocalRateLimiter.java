package io.relaygate.ratelimit;

import reactor.core.publisher.Mono;

import java.time.Clock;
import java.util.concurrent.ConcurrentHashMap;

/** In-process limiter for single-node deployments and tests. */
public class LocalRateLimiter implements RateLimiter {
    private final ConcurrentHashMap<String, Buckets> buckets = new ConcurrentHashMap<>();
    private final Clock clock;

    public LocalRateLimiter(Clock clock) {
        this.clock = clock;
    }

    private static final class Buckets {
        final TokenBucket tpm;
        final TokenBucket rpm;

        Buckets(Limits l, long now) {
            tpm = l.tpm() > 0 ? new TokenBucket(l.tpm(), now) : null;
            rpm = l.rpm() > 0 ? new TokenBucket(l.rpm(), now) : null;
        }
    }

    @Override
    public Mono<Decision> acquire(String key, Limits limits, long tokens) {
        if (limits.unlimited()) return Mono.just(Decision.ALLOWED);
        long now = clock.millis();
        Buckets b = buckets.computeIfAbsent(key, k -> new Buckets(limits, now));
        synchronized (b) {
            long wait = 0;
            if (b.tpm != null) wait = Math.max(wait, b.tpm.waitMillis(tokens, now));
            if (b.rpm != null) wait = Math.max(wait, b.rpm.waitMillis(1, now));
            if (wait > 0) return Mono.just(Decision.rejected(wait));
            if (b.tpm != null) b.tpm.take(tokens);
            if (b.rpm != null) b.rpm.take(1);
            return Mono.just(Decision.ALLOWED);
        }
    }

    @Override
    public Mono<Void> adjust(String key, Limits limits, long deltaTokens) {
        Buckets b = buckets.get(key);
        if (b == null || b.tpm == null || deltaTokens == 0) return Mono.empty();
        synchronized (b) {
            b.tpm.adjust(deltaTokens, clock.millis());
        }
        return Mono.empty();
    }

    /** Visible for tests. */
    double availableTokens(String key) {
        Buckets b = buckets.get(key);
        if (b == null || b.tpm == null) return Double.NaN;
        synchronized (b) {
            return b.tpm.available(clock.millis());
        }
    }
}
