package io.relaygate.ratelimit;

import reactor.core.publisher.Mono;

/**
 * Token-aware rate limiter: one request bucket (RPM) and one token bucket (TPM) per tenant.
 * <p>
 * The true token cost of an LLM request is only known after the response finishes. So the gateway
 * <b>pre-deducts</b> an estimate ({@link #acquire}) and <b>settles</b> the difference afterwards ({@link #adjust}):
 * a positive delta charges more, a negative delta refunds.
 */
public interface RateLimiter {

    Mono<Decision> acquire(String key, Limits limits, long tokens);

    Mono<Void> adjust(String key, Limits limits, long deltaTokens);
}
