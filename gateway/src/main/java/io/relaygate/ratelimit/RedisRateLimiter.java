package io.relaygate.ratelimit;

import io.lettuce.core.RedisCommandTimeoutException;
import io.relaygate.metrics.GatewayMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import reactor.core.publisher.Mono;

import java.io.IOException;
import java.net.ConnectException;
import java.net.UnknownHostException;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeoutException;

/**
 * Cluster-wide limiter: RPM and TPM buckets live in one Redis hash and are updated atomically by
 * {@code token_bucket.lua}. Key expiration is extended to at least the full-refill time so negative TPM
 * balances cannot be erased prematurely by key expiry or by concurrent RPM writes on the same hash.
 * <p>
 * Every TPM pre-deduction carries a unique {@code reservationId} stored in a short-lived companion key
 * ({@code relaygate:rl:{tenant}:r:<id>}, sharing the same {@code {tenant}} cluster hash slot):
 * <ul>
 *   <li>Confirmed deduction returns {@link Decision.ReservationStatus#DEDUCTED} with actual deducted tokens.</li>
 *   <li>Fail-open after a definite pre-execution failure returns {@link Decision.ReservationStatus#NOT_DEDUCTED}
 *       (0 reserved; settlement never refunds and instead post-charges actual consumed tokens).</li>
 *   <li>Fail-open after an ambiguous failure (timeout / mid-flight I/O error) returns
 *       {@link Decision.ReservationStatus#UNKNOWN}; settlement reconciles by {@code reservationId} inside Redis
 *       so an executed deduction is settled by delta while an unexecuted one is post-charged by actual usage,
 *       both idempotently.</li>
 * </ul>
 */
public class RedisRateLimiter implements RateLimiter {
    private static final Logger log = LoggerFactory.getLogger(RedisRateLimiter.class);
    @SuppressWarnings("rawtypes")
    private static final RedisScript<List> SCRIPT = RedisScript.of(new ClassPathResource("scripts/token_bucket.lua"), List.class);
    private static final Duration TIMEOUT = Duration.ofMillis(200);

    private final ReactiveStringRedisTemplate redis;
    private final Clock clock;
    private final boolean failOpen;
    private final GatewayMetrics metrics;

    public RedisRateLimiter(ReactiveStringRedisTemplate redis, Clock clock, boolean failOpen) {
        this(redis, clock, failOpen, null);
    }

    public RedisRateLimiter(ReactiveStringRedisTemplate redis, Clock clock, boolean failOpen, GatewayMetrics metrics) {
        this.redis = redis;
        this.clock = clock;
        this.failOpen = failOpen;
        this.metrics = metrics;
    }

    static String key(String tenant) {
        return "relaygate:rl:{" + tenant + "}";
    }

    static String reservationKey(String tenant, String reservationId) {
        return "relaygate:rl:{" + tenant + "}:r:" + reservationId;
    }

    @Override
    public Mono<Decision> acquireRequest(String key, Limits limits) {
        if (limits.rpm() <= 0) return Mono.just(Decision.ALLOWED);
        return run(List.of(key(key)), limits, 1, "acquire_rpm", null)
                .map(r -> ((Number) r.get(0)).longValue() == 1
                        ? Decision.ALLOWED
                        : Decision.rejected(((Number) r.get(1)).longValue()))
                .onErrorResume(e -> {
                    log.warn("rate limiter unavailable for {} (acquire_rpm): {}, failOpen={}", key, e.toString(), failOpen);
                    if (metrics != null) metrics.rateLimitError(key, "acquire_rpm");
                    return Mono.just(failOpen ? Decision.failOpenNotDeducted(null) : Decision.rejected(1000));
                });
    }

    @Override
    public Mono<Decision> acquireTokens(String key, Limits limits, long tokens) {
        return acquireTokens(key, limits, tokens, UUID.randomUUID().toString());
    }

    /** Package-private overload allowing deterministic replay/out-of-order tests with an explicit reservationId. */
    Mono<Decision> acquireTokens(String key, Limits limits, long tokens, String resId) {
        if (limits.tpm() <= 0) return Mono.just(Decision.ALLOWED);
        long requested = Math.max(0, tokens);
        long attempted = Math.min(requested, limits.tpm());
        return run(List.of(key(key), reservationKey(key, resId)), limits, requested, "acquire_tpm", null)
                .map(r -> {
                    if (((Number) r.get(0)).longValue() == 1) {
                        long actualReserved = r.size() > 2 ? ((Number) r.get(2)).longValue() : attempted;
                        return Decision.deducted(actualReserved, resId);
                    }
                    return Decision.rejected(((Number) r.get(1)).longValue());
                })
                .onErrorResume(e -> {
                    log.warn("rate limiter unavailable for {} (acquire_tpm): {}, failOpen={}", key, e.toString(), failOpen);
                    if (metrics != null) metrics.rateLimitError(key, "acquire_tpm");
                    if (!failOpen) return Mono.just(Decision.rejected(1000));
                    if (isDefinitelyNotExecuted(e)) {
                        return Mono.just(Decision.failOpenNotDeducted(resId));
                    }
                    return Mono.just(Decision.failOpenUnknown(attempted, resId));
                });
    }

    @Override
    public Mono<Void> adjustTokens(String key, Limits limits, long deltaTokens) {
        if (limits.tpm() <= 0 || deltaTokens == 0) return Mono.empty();
        // Relative token adjustment is not idempotent: do not blindly retry on ambiguous timeout/IO failures.
        return run(List.of(key(key)), limits, deltaTokens, "adjust_tpm", null)
                .onErrorResume(e -> {
                    log.warn("failed to settle {} tokens for {}: {}", deltaTokens, key, e.toString());
                    if (metrics != null) metrics.rateLimitSettleFailed(key);
                    return Mono.empty();
                })
                .then();
    }

    @Override
    public Mono<Void> settleTokens(String key, Limits limits, Decision reservation, long billableTokens) {
        if (limits.tpm() <= 0 || reservation == null || !reservation.allowed()) return Mono.empty();
        long billable = Math.max(0, billableTokens);
        if (reservation.status() == Decision.ReservationStatus.REJECTED) return Mono.empty();
        if (reservation.status() == Decision.ReservationStatus.DEDUCTED && billable == reservation.reservedTokens()) {
            return Mono.empty();
        }
        String resId = reservation.reservationId();
        if (resId == null || resId.isBlank()) {
            // Defensive fallback when a decision has no reservationId: never refund if not deducted.
            return switch (reservation.status()) {
                case DEDUCTED -> adjustTokens(key, limits, billable - reservation.reservedTokens());
                case NOT_DEDUCTED -> billable == 0 ? Mono.empty() : adjustTokens(key, limits, billable);
                case UNKNOWN, REJECTED -> Mono.empty();
            };
        }
        // Reconcile atomically & idempotently inside Lua:
        // - if reservation exists on Redis -> settle (billable - actualReserved) and mark 'S'
        // - if reservation absent on Redis -> never refund; charge actual billable (> 0) and mark 'S'
        // - if already 'S' -> idempotent no-op
        return run(List.of(key(key), reservationKey(key, resId)), limits, billable, "settle_tpm", "1")
                .onErrorResume(e -> {
                    log.warn("failed to settle reservation {} (status={}, billable={}) for {}: {}",
                            resId, reservation.status(), billable, key, e.toString());
                    if (metrics != null) metrics.rateLimitSettleFailed(key);
                    return Mono.empty();
                })
                .then();
    }

    /**
     * Classifies errors that occurred before Redis could execute the Lua script (connection refused, pre-dispatch
     * failure) vs. ambiguous failures (command timeout, mid-flight I/O error) where execution state is unknown.
     */
    static boolean isDefinitelyNotExecuted(Throwable e) {
        for (Throwable cur = e; cur != null; cur = cur.getCause()) {
            if (cur instanceof TimeoutException
                    || cur instanceof RedisCommandTimeoutException
                    || cur instanceof io.netty.handler.timeout.TimeoutException) {
                return false;
            }
            if (cur instanceof RedisConnectionFailureException
                    || cur instanceof ConnectException
                    || cur instanceof UnknownHostException) {
                return true;
            }
        }
        for (Throwable cur = e; cur != null; cur = cur.getCause()) {
            if (cur instanceof IOException) return false;
        }
        return true;
    }

    @SuppressWarnings("unchecked")
    private Mono<List<Object>> run(List<String> keys, Limits limits, long cost, String mode, String extra) {
        List<String> args = extra == null
                ? List.of(Long.toString(clock.millis()), Long.toString(limits.tpm()), Long.toString(limits.rpm()),
                        Long.toString(cost), mode)
                : List.of(Long.toString(clock.millis()), Long.toString(limits.tpm()), Long.toString(limits.rpm()),
                        Long.toString(cost), mode, extra);
        return redis.execute(SCRIPT, keys, args)
                .next()
                .map(r -> (List<Object>) r)
                .timeout(TIMEOUT);
    }
}
