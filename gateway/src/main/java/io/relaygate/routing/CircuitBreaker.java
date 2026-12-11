package io.relaygate.routing;

import java.util.Arrays;

/**
 * Count-based sliding-window circuit breaker.
 * <pre>
 * CLOSED --(failure rate >= threshold over the last N calls)--> OPEN
 * OPEN   --(open duration elapsed, next request is the probe)--> HALF_OPEN
 * HALF_OPEN --(probe succeeds)--> CLOSED     HALF_OPEN --(probe fails)--> OPEN
 * </pre>
 * Only one probe is allowed in HALF_OPEN, so a recovering upstream is not hit by a thundering herd.
 * Methods are synchronized: the critical sections are a few field writes, and contention is per deployment.
 */
public final class CircuitBreaker {
    public enum State {CLOSED, OPEN, HALF_OPEN}

    private final int windowSize;
    private final int minCalls;
    private final double failureRateThreshold;
    private final long openMillis;

    private final boolean[] window;
    private int pos;
    private int count;
    private int failures;
    private State state = State.CLOSED;
    private long openUntil;
    private boolean probeInFlight;

    public CircuitBreaker(int windowSize, int minCalls, double failureRateThreshold, long openMillis) {
        this.windowSize = windowSize;
        this.minCalls = minCalls;
        this.failureRateThreshold = failureRateThreshold;
        this.openMillis = openMillis;
        this.window = new boolean[windowSize];
    }

    /** Side-effect free check used when ordering candidates. */
    public synchronized boolean isAvailable(long now) {
        return switch (state) {
            case CLOSED -> true;
            case OPEN -> now >= openUntil;
            case HALF_OPEN -> !probeInFlight;
        };
    }

    /** Called right before sending a request. May move OPEN to HALF_OPEN and claim the single probe slot. */
    public synchronized boolean tryAcquire(long now) {
        switch (state) {
            case CLOSED:
                return true;
            case OPEN:
                if (now < openUntil) return false;
                state = State.HALF_OPEN;
                probeInFlight = true;
                return true;
            default:
                if (probeInFlight) return false;
                probeInFlight = true;
                return true;
        }
    }

    public synchronized void onSuccess(long now) {
        if (state == State.HALF_OPEN) {
            state = State.CLOSED;
            reset();
            return;
        }
        if (state == State.CLOSED) {
            record(false);
            tripIfNeeded(now);
        }
    }

    public synchronized void onFailure(long now) {
        switch (state) {
            case HALF_OPEN -> open(now);
            case CLOSED -> {
                record(true);
                tripIfNeeded(now);
            }
            default -> {
            }
        }
    }

    /** The call ended without telling anything about upstream health (client cancelled, bad request). */
    public synchronized void onIgnored() {
        if (state == State.HALF_OPEN) probeInFlight = false;
    }

    public synchronized State state() {
        return state;
    }

    public synchronized double failureRate() {
        return count == 0 ? 0 : (double) failures / count;
    }

    /** Evaluated after every recorded outcome: the window can reach minCalls on a success too. */
    private void tripIfNeeded(long now) {
        if (count >= minCalls && (double) failures / count >= failureRateThreshold) open(now);
    }

    private void record(boolean failure) {
        if (count == windowSize) {
            if (window[pos]) failures--;
        } else {
            count++;
        }
        window[pos] = failure;
        if (failure) failures++;
        pos = (pos + 1) % windowSize;
    }

    private void open(long now) {
        state = State.OPEN;
        openUntil = now + openMillis;
        reset();
    }

    private void reset() {
        Arrays.fill(window, false);
        pos = 0;
        count = 0;
        failures = 0;
        probeInFlight = false;
    }
}
