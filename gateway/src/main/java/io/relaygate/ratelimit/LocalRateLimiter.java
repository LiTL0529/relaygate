package io.relaygate.ratelimit;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import reactor.core.publisher.Mono;

import java.time.Clock;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/** In-process limiter for single-node deployments and tests; mirrors {@code token_bucket.lua} semantics. */
public class LocalRateLimiter implements RateLimiter {
    private final ConcurrentHashMap<String, Buckets> buckets = new ConcurrentHashMap<>();
    private final Cache<String, Boolean> settledReservations = Caffeine.newBuilder()
            .maximumSize(100_000)
            .expireAfterWrite(Duration.ofMinutes(10))
            .build();
    private final Clock clock;

    public LocalRateLimiter(Clock clock) {
        this.clock = clock;
    }

    private static final class Buckets {
        TokenBucket tpm;
        TokenBucket rpm;

        Buckets(Limits l, long now) {
            reconcile(l, now);
        }

        void reconcile(Limits l, long now) {
            if (l.tpm() > 0 && (tpm == null || tpm.capacity() != l.tpm())) {
                tpm = new TokenBucket(l.tpm(), now);
            } else if (l.tpm() <= 0) {
                tpm = null;
            }
            if (l.rpm() > 0 && (rpm == null || rpm.capacity() != l.rpm())) {
                rpm = new TokenBucket(l.rpm(), now);
            } else if (l.rpm() <= 0) {
                rpm = null;
            }
        }
    }

    @Override
    public Mono<Decision> acquireRequest(String key, Limits limits) {
        if (limits.rpm() <= 0) return Mono.just(Decision.ALLOWED);
        long now = clock.millis();
        Buckets b = buckets.computeIfAbsent(key, k -> new Buckets(limits, now));
        synchronized (b) {
            b.reconcile(limits, now);
            long wait = b.rpm.waitMillis(1, now);
            if (wait > 0) return Mono.just(Decision.rejected(wait));
            b.rpm.take(1);
            return Mono.just(Decision.ALLOWED);
        }
    }

    @Override
    public Mono<Decision> acquireTokens(String key, Limits limits, long tokens) {
        if (limits.tpm() <= 0) return Mono.just(Decision.ALLOWED);
        long now = clock.millis();
        Buckets b = buckets.computeIfAbsent(key, k -> new Buckets(limits, now));
        synchronized (b) {
            b.reconcile(limits, now);
            long wait = b.tpm.waitMillis(tokens, now);
            if (wait > 0) return Mono.just(Decision.rejected(wait));
            long reserved = Math.min(Math.max(0, tokens), limits.tpm());
            b.tpm.take(reserved);
            return Mono.just(Decision.deducted(reserved, UUID.randomUUID().toString()));
        }
    }

    @Override
    public Mono<Void> adjustTokens(String key, Limits limits, long deltaTokens) {
        if (limits.tpm() <= 0 || deltaTokens == 0) return Mono.empty();
        long now = clock.millis();
        Buckets b = buckets.computeIfAbsent(key, k -> new Buckets(limits, now));
        synchronized (b) {
            b.reconcile(limits, now);
            b.tpm.adjust(deltaTokens, now);
        }
        return Mono.empty();
    }

    @Override
    public Mono<Void> settleTokens(String key, Limits limits, Decision reservation, long billableTokens) {
        if (limits.tpm() <= 0 || reservation == null || !reservation.allowed()) return Mono.empty();
        String resId = reservation.reservationId();
        if (resId != null && settledReservations.asMap().putIfAbsent(resId, Boolean.TRUE) != null) {
            return Mono.empty();
        }
        long billable = Math.max(0, billableTokens);
        return switch (reservation.status()) {
            case DEDUCTED -> {
                long delta = billable - reservation.reservedTokens();
                yield delta == 0 ? Mono.empty() : adjustTokens(key, limits, delta);
            }
            case NOT_DEDUCTED -> billable == 0 ? Mono.empty() : adjustTokens(key, limits, billable);
            case UNKNOWN, REJECTED -> Mono.empty();
        };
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
