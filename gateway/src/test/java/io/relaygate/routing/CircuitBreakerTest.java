package io.relaygate.routing;

import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class CircuitBreakerTest {

    private static CircuitBreaker.Permit acquire(CircuitBreaker b, long now) {
        Optional<CircuitBreaker.Permit> p = b.tryAcquire(now);
        assertThat(p).isPresent();
        return p.get();
    }

    @Test
    void opensWhenFailureRateCrossesThresholdAfterMinCalls() {
        CircuitBreaker b = new CircuitBreaker(10, 4, 0.5, 1000);
        b.onFailure(acquire(b, 0), 0);
        b.onFailure(acquire(b, 0), 0);
        b.onFailure(acquire(b, 0), 0);
        assertThat(b.state()).as("below min calls").isEqualTo(CircuitBreaker.State.CLOSED);
        b.onSuccess(acquire(b, 0), 0);
        assertThat(b.state()).as("3/4 failed").isEqualTo(CircuitBreaker.State.OPEN);
        assertThat(b.tryAcquire(500)).isEmpty();
        assertThat(b.isAvailable(500)).isFalse();
    }

    @Test
    void halfOpenAllowsExactlyOneProbe() {
        CircuitBreaker b = new CircuitBreaker(10, 2, 0.5, 1000);
        b.onFailure(acquire(b, 0), 0);
        b.onFailure(acquire(b, 0), 0);
        assertThat(b.state()).isEqualTo(CircuitBreaker.State.OPEN);

        CircuitBreaker.Permit probe = acquire(b, 1000);
        assertThat(probe.isProbe()).isTrue();
        assertThat(b.state()).isEqualTo(CircuitBreaker.State.HALF_OPEN);
        assertThat(b.tryAcquire(1001)).as("no second probe").isEmpty();

        b.onSuccess(probe, 1002);
        assertThat(b.state()).isEqualTo(CircuitBreaker.State.CLOSED);
        assertThat(b.tryAcquire(1002)).isPresent();
    }

    @Test
    void failedProbeReopens() {
        CircuitBreaker b = new CircuitBreaker(10, 2, 0.5, 1000);
        b.onFailure(acquire(b, 0), 0);
        b.onFailure(acquire(b, 0), 0);
        CircuitBreaker.Permit probe = acquire(b, 1000);
        b.onFailure(probe, 1000);
        assertThat(b.state()).isEqualTo(CircuitBreaker.State.OPEN);
        assertThat(b.tryAcquire(1500)).isEmpty();
        assertThat(b.tryAcquire(2000)).isPresent();
    }

    @Test
    void cancelledProbeReleasesTheSlotAndCannotAffectReacquiredProbe() {
        CircuitBreaker b = new CircuitBreaker(10, 2, 0.5, 1000);
        b.onFailure(acquire(b, 0), 0);
        b.onFailure(acquire(b, 0), 0);

        CircuitBreaker.Permit probe1 = acquire(b, 1000);
        b.onIgnored(probe1);
        assertThat(b.state()).isEqualTo(CircuitBreaker.State.HALF_OPEN);

        CircuitBreaker.Permit probe2 = acquire(b, 1001);
        assertThat(probe2.probeId()).isNotEqualTo(probe1.probeId());
        assertThat(b.tryAcquire(1002)).isEmpty();

        // Late or duplicate callbacks on the already-cancelled probe1 must be ignored.
        b.onIgnored(probe1);
        b.onSuccess(probe1, 1002);
        b.onFailure(probe1, 1002);
        assertThat(b.state()).isEqualTo(CircuitBreaker.State.HALF_OPEN);
        assertThat(b.tryAcquire(1003)).isEmpty();

        b.onSuccess(probe2, 1004);
        assertThat(b.state()).isEqualTo(CircuitBreaker.State.CLOSED);
    }

    @Test
    void staleCallbacksFromPreviousClosedGenerationCannotPerturbHalfOpenProbe() {
        for (String callback : new String[]{"ignored", "success", "failure"}) {
            CircuitBreaker b = new CircuitBreaker(10, 1, 1.0, 100);
            CircuitBreaker.Permit oldA = acquire(b, 0);
            CircuitBreaker.Permit oldB = acquire(b, 1);
            b.onFailure(oldB, 2); // trips breaker while oldA is still in flight
            assertThat(b.state()).isEqualTo(CircuitBreaker.State.OPEN);

            CircuitBreaker.Permit probeC = acquire(b, 102);
            assertThat(probeC.isProbe()).isTrue();
            assertThat(b.state()).isEqualTo(CircuitBreaker.State.HALF_OPEN);
            assertThat(b.tryAcquire(103)).as("second probe rejected").isEmpty();

            switch (callback) {
                case "ignored" -> b.onIgnored(oldA);
                case "success" -> b.onSuccess(oldA, 104);
                case "failure" -> b.onFailure(oldA, 104);
            }

            assertThat(b.state()).as("after stale %s", callback).isEqualTo(CircuitBreaker.State.HALF_OPEN);
            assertThat(b.tryAcquire(105)).as("still rejects second probe after stale %s", callback).isEmpty();

            // Active probe still controls transition.
            b.onSuccess(probeC, 106);
            assertThat(b.state()).isEqualTo(CircuitBreaker.State.CLOSED);
        }
    }

    @Test
    void staleCallbacksCannotPolluteNewClosedWindowAfterRecovery() {
        CircuitBreaker b = new CircuitBreaker(4, 1, 1.0, 100);
        CircuitBreaker.Permit oldA = acquire(b, 0);
        CircuitBreaker.Permit oldB = acquire(b, 1);
        b.onFailure(oldB, 2);

        CircuitBreaker.Permit probe = acquire(b, 102);
        b.onSuccess(probe, 103);
        assertThat(b.state()).isEqualTo(CircuitBreaker.State.CLOSED);
        assertThat(b.failureRate()).isZero();

        // Stale failure from generation 0 arrives after recovery to generation 3.
        b.onFailure(oldA, 104);
        assertThat(b.state()).isEqualTo(CircuitBreaker.State.CLOSED);
        assertThat(b.failureRate()).isZero();
    }

    @Test
    void permitCanOnlyBeSettledOnce() {
        CircuitBreaker b = new CircuitBreaker(4, 2, 0.5, 1000);
        CircuitBreaker.Permit p = acquire(b, 0);
        b.onFailure(p, 0);
        b.onFailure(p, 1); // duplicate settlement must be ignored
        assertThat(b.state()).isEqualTo(CircuitBreaker.State.CLOSED);
    }

    @Test
    void slidingWindowForgetsOldFailures() {
        CircuitBreaker b = new CircuitBreaker(4, 4, 0.75, 1000);
        b.onFailure(acquire(b, 0), 0);
        b.onFailure(acquire(b, 0), 0);
        b.onSuccess(acquire(b, 0), 0);
        b.onSuccess(acquire(b, 0), 0);
        b.onSuccess(acquire(b, 0), 0);
        b.onSuccess(acquire(b, 0), 0); // window now holds 4 successes: the 2 failures slid out
        assertThat(b.failureRate()).isZero();
        b.onFailure(acquire(b, 0), 0);
        b.onFailure(acquire(b, 0), 0);
        assertThat(b.state()).isEqualTo(CircuitBreaker.State.CLOSED);
    }
}
