package io.relaygate.routing;

import java.util.Arrays;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Count-based sliding-window circuit breaker with generational permits.
 * <pre>
 * CLOSED --(failure rate >= threshold over the last N calls)--> OPEN
 * OPEN   --(open duration elapsed, next request is the probe)--> HALF_OPEN
 * HALF_OPEN --(probe succeeds)--> CLOSED     HALF_OPEN --(probe fails)--> OPEN
 * </pre>
 * Only one probe is allowed in HALF_OPEN, so a recovering upstream is not hit by a thundering herd.
 * Every admitted call receives a single-use {@link Permit} bound to the breaker's generation (and probe id when
 * probing), so stale callbacks from earlier cycles or cancelled probes cannot perturb HALF_OPEN or a new CLOSED
 * window. Methods are synchronized: the critical sections are a few field writes, and contention is per deployment.
 */
public final class CircuitBreaker {
    public enum State {CLOSED, OPEN, HALF_OPEN}

    /** Single-use execution permit carrying the breaker generation and probe identity at admission time. */
    public static final class Permit {
        private final CircuitBreaker owner;
        private final long generation;
        private final boolean probe;
        private final long probeId;
        private final AtomicBoolean settled = new AtomicBoolean();

        private Permit(CircuitBreaker owner, long generation, boolean probe, long probeId) {
            this.owner = owner;
            this.generation = generation;
            this.probe = probe;
            this.probeId = probeId;
        }

        boolean markSettled() {
            return settled.compareAndSet(false, true);
        }

        public long generation() {
            return generation;
        }

        public boolean isProbe() {
            return probe;
        }

        public long probeId() {
            return probeId;
        }
    }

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
    private long generation;
    private long probeSeq;
    private long activeProbeId;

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
    public synchronized Optional<Permit> tryAcquire(long now) {
        switch (state) {
            case CLOSED:
                return Optional.of(new Permit(this, generation, false, 0));
            case OPEN:
                if (now < openUntil) return Optional.empty();
                state = State.HALF_OPEN;
                generation++;
                probeInFlight = true;
                activeProbeId = ++probeSeq;
                return Optional.of(new Permit(this, generation, true, activeProbeId));
            default:
                if (probeInFlight) return Optional.empty();
                probeInFlight = true;
                activeProbeId = ++probeSeq;
                return Optional.of(new Permit(this, generation, true, activeProbeId));
        }
    }

    public synchronized void onSuccess(Permit permit, long now) {
        if (!acceptPermit(permit)) return;
        if (state == State.HALF_OPEN) {
            if (!isActiveProbe(permit)) return;
            state = State.CLOSED;
            generation++;
            reset();
            return;
        }
        if (state == State.CLOSED && !permit.probe) {
            record(false);
            tripIfNeeded(now);
        }
    }

    public synchronized void onFailure(Permit permit, long now) {
        if (!acceptPermit(permit)) return;
        switch (state) {
            case HALF_OPEN -> {
                if (isActiveProbe(permit)) open(now);
            }
            case CLOSED -> {
                if (!permit.probe) {
                    record(true);
                    tripIfNeeded(now);
                }
            }
            default -> {
            }
        }
    }

    /** The call ended without telling anything about upstream health (client cancelled, bad request). */
    public synchronized void onIgnored(Permit permit) {
        if (!acceptPermit(permit)) return;
        if (state == State.HALF_OPEN && isActiveProbe(permit)) {
            probeInFlight = false;
            activeProbeId = 0;
        }
    }

    public synchronized State state() {
        return state;
    }

    public synchronized double failureRate() {
        return count == 0 ? 0 : (double) failures / count;
    }

    private boolean acceptPermit(Permit permit) {
        return permit != null && permit.owner == this && permit.markSettled() && permit.generation == generation;
    }

    private boolean isActiveProbe(Permit permit) {
        return permit.probe && probeInFlight && permit.probeId == activeProbeId;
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
        generation++;
        reset();
    }

    private void reset() {
        Arrays.fill(window, false);
        pos = 0;
        count = 0;
        failures = 0;
        probeInFlight = false;
        activeProbeId = 0;
    }
}
