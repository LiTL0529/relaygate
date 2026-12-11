package io.relaygate.ratelimit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import reactor.core.publisher.Mono;

import java.time.Clock;
import java.time.Duration;
import java.util.List;

/**
 * Cluster-wide limiter: both buckets live in one Redis hash and are checked-and-deducted by one Lua script,
 * so the check and the deduction are atomic across all gateway nodes (no read-modify-write race).
 * <p>
 * Failure policy is configurable: fail-open (default) keeps serving when Redis is down, because an LLM gateway
 * going dark is usually worse than a short window of unenforced quota.
 */
public class RedisRateLimiter implements RateLimiter {
    private static final Logger log = LoggerFactory.getLogger(RedisRateLimiter.class);
    @SuppressWarnings("rawtypes")
    private static final RedisScript<List> SCRIPT = RedisScript.of(new ClassPathResource("scripts/token_bucket.lua"), List.class);
    private static final Duration TIMEOUT = Duration.ofMillis(200);

    private final ReactiveStringRedisTemplate redis;
    private final Clock clock;
    private final boolean failOpen;

    public RedisRateLimiter(ReactiveStringRedisTemplate redis, Clock clock, boolean failOpen) {
        this.redis = redis;
        this.clock = clock;
        this.failOpen = failOpen;
    }

    static String key(String tenant) {
        return "relaygate:rl:{" + tenant + "}";
    }

    @Override
    public Mono<Decision> acquire(String key, Limits limits, long tokens) {
        if (limits.unlimited()) return Mono.just(Decision.ALLOWED);
        return run(key, limits, tokens, "acquire")
                .map(r -> ((Number) r.get(0)).longValue() == 1 ? Decision.ALLOWED : Decision.rejected(((Number) r.get(1)).longValue()))
                .onErrorResume(e -> {
                    log.warn("rate limiter unavailable ({}), failOpen={}", e.toString(), failOpen);
                    return Mono.just(failOpen ? Decision.ALLOWED : Decision.rejected(1000));
                });
    }

    @Override
    public Mono<Void> adjust(String key, Limits limits, long deltaTokens) {
        if (limits.tpm() <= 0 || deltaTokens == 0) return Mono.empty();
        return run(key, limits, deltaTokens, "adjust")
                .onErrorResume(e -> {
                    log.warn("failed to settle {} tokens for {}: {}", deltaTokens, key, e.toString());
                    return Mono.empty();
                })
                .then();
    }

    @SuppressWarnings("unchecked")
    private Mono<List<Object>> run(String tenant, Limits limits, long cost, String mode) {
        return redis.execute(SCRIPT, List.of(key(tenant)),
                        List.of(Long.toString(clock.millis()), Long.toString(limits.tpm()), Long.toString(limits.rpm()),
                                Long.toString(cost), mode))
                .next()
                .map(r -> (List<Object>) r)
                .timeout(TIMEOUT);
    }
}
