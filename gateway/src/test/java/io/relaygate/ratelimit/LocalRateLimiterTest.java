package io.relaygate.ratelimit;

import io.relaygate.MutableClock;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

class LocalRateLimiterTest {
    private final MutableClock clock = new MutableClock(1_000_000);
    private final LocalRateLimiter limiter = new LocalRateLimiter(clock);
    private final Limits limits = new Limits(6000, 1000); // 100 tokens/s

    @Test
    void preDeductsAndRejectsWithRetryAfter() {
        assertThat(limiter.acquire("t", limits, 5000).block().allowed()).isTrue();
        Decision d = limiter.acquire("t", limits, 2000).block();
        assertThat(d.allowed()).isFalse();
        // 1000 available, need 2000 -> 1000 tokens at 0.1 token/ms = 10s
        assertThat(d.retryAfterMillis()).isEqualTo(10_000);
    }

    @Test
    void settlementRefundsUnusedReservation() {
        limiter.acquire("t", limits, 5000).block();           // reserved max_tokens worth
        limiter.adjust("t", limits, 300 - 5000).block();       // actual usage was 300
        assertThat(limiter.availableTokens("t")).isCloseTo(5700, within(0.01));
    }

    @Test
    void underestimateIsChargedAndCanGoIntoDebt() {
        limiter.acquire("t", limits, 6000).block();
        limiter.adjust("t", limits, 1000).block();             // response was bigger than reserved
        assertThat(limiter.availableTokens("t")).isCloseTo(-1000, within(0.01));
        assertThat(limiter.acquire("t", limits, 1).block().allowed()).isFalse();
        clock.advance(10_010);                                  // debt repaid by refill
        assertThat(limiter.acquire("t", limits, 1).block().allowed()).isTrue();
    }

    @Test
    void refillsContinuously() {
        limiter.acquire("t", limits, 6000).block();
        clock.advance(1000);
        assertThat(limiter.availableTokens("t")).isCloseTo(100, within(0.01));
    }

    @Test
    void requestBucketIsIndependent() {
        Limits rpmOnly = new Limits(0, 2);
        assertThat(limiter.acquire("r", rpmOnly, 1).block().allowed()).isTrue();
        assertThat(limiter.acquire("r", rpmOnly, 1).block().allowed()).isTrue();
        assertThat(limiter.acquire("r", rpmOnly, 1).block().allowed()).isFalse();
    }

    @Test
    void oversizedRequestIsClampedToCapacity() {
        assertThat(limiter.acquire("t", limits, 1_000_000).block().allowed()).isTrue();
    }
}
