package io.relaygate.routing;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class CircuitBreakerTest {

    @Test
    void opensWhenFailureRateCrossesThresholdAfterMinCalls() {
        CircuitBreaker b = new CircuitBreaker(10, 4, 0.5, 1000);
        b.onFailure(0);
        b.onFailure(0);
        b.onFailure(0);
        assertThat(b.state()).as("below min calls").isEqualTo(CircuitBreaker.State.CLOSED);
        b.onSuccess(0);
        assertThat(b.state()).as("3/4 failed").isEqualTo(CircuitBreaker.State.OPEN);
        assertThat(b.tryAcquire(500)).isFalse();
        assertThat(b.isAvailable(500)).isFalse();
    }

    @Test
    void halfOpenAllowsExactlyOneProbe() {
        CircuitBreaker b = new CircuitBreaker(10, 2, 0.5, 1000);
        b.onFailure(0);
        b.onFailure(0);
        assertThat(b.state()).isEqualTo(CircuitBreaker.State.OPEN);

        assertThat(b.tryAcquire(1000)).as("first caller after cool-down becomes the probe").isTrue();
        assertThat(b.state()).isEqualTo(CircuitBreaker.State.HALF_OPEN);
        assertThat(b.tryAcquire(1001)).as("no second probe").isFalse();

        b.onSuccess(0);
        assertThat(b.state()).isEqualTo(CircuitBreaker.State.CLOSED);
        assertThat(b.tryAcquire(1002)).isTrue();
    }

    @Test
    void failedProbeReopens() {
        CircuitBreaker b = new CircuitBreaker(10, 2, 0.5, 1000);
        b.onFailure(0);
        b.onFailure(0);
        assertThat(b.tryAcquire(1000)).isTrue();
        b.onFailure(1000);
        assertThat(b.state()).isEqualTo(CircuitBreaker.State.OPEN);
        assertThat(b.tryAcquire(1500)).isFalse();
        assertThat(b.tryAcquire(2000)).isTrue();
    }

    @Test
    void cancelledProbeReleasesTheSlot() {
        CircuitBreaker b = new CircuitBreaker(10, 2, 0.5, 1000);
        b.onFailure(0);
        b.onFailure(0);
        assertThat(b.tryAcquire(1000)).isTrue();
        b.onIgnored();
        assertThat(b.tryAcquire(1001)).isTrue();
    }

    @Test
    void slidingWindowForgetsOldFailures() {
        CircuitBreaker b = new CircuitBreaker(4, 4, 0.75, 1000);
        b.onFailure(0);
        b.onFailure(0);
        b.onSuccess(0);
        b.onSuccess(0);
        b.onSuccess(0);
        b.onSuccess(0); // window now holds 4 successes: the 2 failures slid out
        assertThat(b.failureRate()).isZero();
        b.onFailure(0);
        b.onFailure(0);
        assertThat(b.state()).isEqualTo(CircuitBreaker.State.CLOSED);
    }
}
