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
        assertThat(limiter.acquireTokens("t", limits, 5000).block().allowed()).isTrue();
        Decision d = limiter.acquireTokens("t", limits, 2000).block();
        assertThat(d.allowed()).isFalse();
        // 1000 available, need 2000 -> 1000 tokens at 0.1 token/ms = 10s
        assertThat(d.retryAfterMillis()).isEqualTo(10_000);
    }

    @Test
    void settlementRefundsUnusedReservation() {
        limiter.acquireTokens("t", limits, 5000).block();
        limiter.adjustTokens("t", limits, 300 - 5000).block();
        assertThat(limiter.availableTokens("t")).isCloseTo(5700, within(0.01));
    }

    @Test
    void underestimateIsChargedAndCanGoIntoDebt() {
        limiter.acquireTokens("t", limits, 6000).block();
        limiter.adjustTokens("t", limits, 1000).block();
        assertThat(limiter.availableTokens("t")).isCloseTo(-1000, within(0.01));
        assertThat(limiter.acquireTokens("t", limits, 1).block().allowed()).isFalse();
        clock.advance(10_010);
        assertThat(limiter.acquireTokens("t", limits, 1).block().allowed()).isTrue();
    }

    @Test
    void negativeBalance150UnderTpm100Has50At120sAndFull100At150s() {
        Limits tpm100 = new Limits(100, 50);
        assertThat(limiter.acquireTokens("debt", tpm100, 100).block().allowed()).isTrue(); // balance = 0
        limiter.adjustTokens("debt", tpm100, 150).block();                                 // balance = -150
        assertThat(limiter.availableTokens("debt")).isCloseTo(-150, within(0.01));

        // 120s later: -150 + 200 = 50 available
        clock.advance(120_000);
        assertThat(limiter.availableTokens("debt")).isCloseTo(50, within(0.01));
        Decision tooMuch = limiter.acquireTokens("debt", tpm100, 51).block();
        assertThat(tooMuch.allowed()).isFalse();
        assertThat(tooMuch.retryAfterMillis()).isEqualTo(600);

        // 150s total (another 30s): -150 + 250 = 100 (full capacity)
        clock.advance(30_000);
        assertThat(limiter.availableTokens("debt")).isCloseTo(100, within(0.01));
        assertThat(limiter.acquireTokens("debt", tpm100, 100).block().allowed()).isTrue();
        assertThat(limiter.acquireTokens("debt", tpm100, 1).block().allowed()).isFalse();
    }

    @Test
    void refillsContinuously() {
        limiter.acquireTokens("t", limits, 6000).block();
        clock.advance(1000);
        assertThat(limiter.availableTokens("t")).isCloseTo(100, within(0.01));
    }

    @Test
    void requestBucketIsIndependentOfTokenBucket() {
        Limits rpmAndTpm = new Limits(100, 2);
        assertThat(limiter.acquireRequest("r", rpmAndTpm).block().allowed()).isTrue();
        assertThat(limiter.acquireRequest("r", rpmAndTpm).block().allowed()).isTrue();
        assertThat(limiter.acquireRequest("r", rpmAndTpm).block().allowed()).isFalse();
        // RPM exhaustion does not consume TPM balance.
        assertThat(limiter.acquireTokens("r", rpmAndTpm, 100).block().allowed()).isTrue();
    }

    @Test
    void oversizedRequestIsClampedToCapacity() {
        Decision d = limiter.acquireTokens("t", limits, 1_000_000).block();
        assertThat(d.allowed()).isTrue();
        assertThat(d.status()).isEqualTo(Decision.ReservationStatus.DEDUCTED);
        assertThat(d.reservedTokens()).isEqualTo(limits.tpm());
    }

    @Test
    void settleTokensHandlesDeductedNotDeductedUnknownAndIdempotency() {
        Limits quota = new Limits(1000, 0);
        // Drain to 10 remaining.
        Decision init = limiter.acquireTokens("audit", quota, 990).block();
        assertThat(init.status()).isEqualTo(Decision.ReservationStatus.DEDUCTED);
        assertThat(limiter.availableTokens("audit")).isCloseTo(10, within(0.01));

        // 1. NOT_DEDUCTED fail-open must NEVER refund; charges actual 15 -> 10 - 15 = -5.
        Decision notDeducted = Decision.failOpenNotDeducted("res-nd-1");
        limiter.settleTokens("audit", quota, notDeducted, 15).block();
        assertThat(limiter.availableTokens("audit")).isCloseTo(-5, within(0.01));

        // Duplicate settlement for same reservationId is a no-op.
        limiter.settleTokens("audit", quota, notDeducted, 15).block();
        assertThat(limiter.availableTokens("audit")).isCloseTo(-5, within(0.01));

        // NOT_DEDUCTED with billable=0 never refunds.
        limiter.settleTokens("audit", quota, Decision.failOpenNotDeducted("res-nd-0"), 0).block();
        assertThat(limiter.availableTokens("audit")).isCloseTo(-5, within(0.01));

        // 2. DEDUCTED settles exact delta once and ignores duplicate settlement.
        Decision d = limiter.acquireTokens("ded", quota, 73).block();
        assertThat(d.reservedTokens()).isEqualTo(73);
        limiter.settleTokens("ded", quota, d, 15).block();
        assertThat(limiter.availableTokens("ded")).isCloseTo(985, within(0.01));
        limiter.settleTokens("ded", quota, d, 15).block();
        assertThat(limiter.availableTokens("ded")).isCloseTo(985, within(0.01));
    }
}
