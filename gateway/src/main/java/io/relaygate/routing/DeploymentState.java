package io.relaygate.routing;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/** Live health and latency statistics of one deployment. */
public final class DeploymentState {
    private static final double ALPHA = 0.2;

    private final Deployment deployment;
    private final CircuitBreaker breaker;
    private final AtomicInteger inflight = new AtomicInteger();
    /** EWMA of time-to-first-token in microseconds, stored as double bits; negative = no sample yet. */
    private final AtomicLong ewmaTtftBits = new AtomicLong(Double.doubleToLongBits(-1));
    private final LongAdder successes = new LongAdder();
    private final LongAdder failures = new LongAdder();

    public DeploymentState(Deployment deployment, CircuitBreaker breaker) {
        this.deployment = deployment;
        this.breaker = breaker;
    }

    public void recordTtft(long nanos) {
        double sample = nanos / 1000.0;
        while (true) {
            long bits = ewmaTtftBits.get();
            double cur = Double.longBitsToDouble(bits);
            double next = cur < 0 ? sample : cur + ALPHA * (sample - cur);
            if (ewmaTtftBits.compareAndSet(bits, Double.doubleToLongBits(next))) return;
        }
    }

    /** Milliseconds, or -1 when unknown. */
    public double ewmaTtftMillis() {
        double v = Double.longBitsToDouble(ewmaTtftBits.get());
        return v < 0 ? -1 : v / 1000.0;
    }

    /**
     * Routing score for LEAST_LATENCY, lower is better. Unknown latency scores 0 so new or recovered
     * deployments get explored; in-flight load inflates the score so one fast deployment is not flooded.
     */
    public double score() {
        double ttft = ewmaTtftMillis();
        return (ttft < 0 ? 0 : ttft) * (1 + inflight.get());
    }

    public void onSuccess(CircuitBreaker.Permit permit, long now) {
        successes.increment();
        breaker.onSuccess(permit, now);
    }

    public void onFailure(CircuitBreaker.Permit permit, long now) {
        failures.increment();
        breaker.onFailure(permit, now);
    }

    public void onIgnored(CircuitBreaker.Permit permit) {
        breaker.onIgnored(permit);
    }

    public Deployment deployment() {
        return deployment;
    }

    public CircuitBreaker breaker() {
        return breaker;
    }

    public AtomicInteger inflight() {
        return inflight;
    }

    public long successes() {
        return successes.sum();
    }

    public long failures() {
        return failures.sum();
    }
}
