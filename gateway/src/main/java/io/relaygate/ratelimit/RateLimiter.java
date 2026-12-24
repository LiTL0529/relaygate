package io.relaygate.ratelimit;

import reactor.core.publisher.Mono;

/**
 * Token-aware rate limiter with separate entry request (RPM) and upstream token (TPM) buckets per tenant.
 * <p>
 * Every valid request first checks {@link #acquireRequest} (RPM) before cache lookup or embedding calls.
 * Only requests that actually invoke an upstream model call {@link #acquireTokens} (TPM
 * pre-deduction) and later {@link #settleTokens} using the returned {@link Decision} (carrying reservation status,
 * actual deducted amount, and reservation ID).
 */
public interface RateLimiter {

    /** Entry-level RPM check (1 request). Applied before cache lookup and embedding. */
    Mono<Decision> acquireRequest(String key, Limits limits);

    /** Upstream TPM pre-deduction. Applied only by executors that actually call an upstream model. */
    Mono<Decision> acquireTokens(String key, Limits limits, long tokens);

    /**
     * Direct relative TPM adjustment (positive charges more, negative refunds). Prefer {@link #settleTokens} for
     * request-lifecycle settlement so fail-open / ambiguous pre-deductions can never issue spurious refunds.
     */
    Mono<Void> adjustTokens(String key, Limits limits, long deltaTokens);

    /**
     * Settles TPM consumption against a prior {@link #acquireTokens} {@link Decision}.
     * <ul>
     *   <li>{@link Decision.ReservationStatus#DEDUCTED}: adjusts by {@code billableTokens - reservedTokens}.</li>
     *   <li>{@link Decision.ReservationStatus#NOT_DEDUCTED}: never refunds; charges actual {@code billableTokens}
     *       when positive.</li>
     *   <li>{@link Decision.ReservationStatus#UNKNOWN}: reconciles by {@code reservationId} in the backing store
     *       to either settle the actual deduction or post-charge {@code billableTokens}, idempotently.</li>
     * </ul>
     */
    default Mono<Void> settleTokens(String key, Limits limits, Decision reservation, long billableTokens) {
        if (limits.tpm() <= 0 || reservation == null || !reservation.allowed()) return Mono.empty();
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
}
