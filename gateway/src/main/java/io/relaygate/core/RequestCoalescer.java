package io.relaygate.core;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.relaygate.cache.CacheStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.Disposable;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.time.Duration;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Single-instance in-flight request coalescer (singleflight) for exact-cacheable non-stream requests.
 * <p>
 * Key invariants:
 * <ul>
 *   <li>Only the single elected {@link Leader} executes the upstream call; overlapping same-key callers join as
 *       {@link Waiter}s and subscribe to a shared {@link Sinks.One} carrying the aggregated completion.</li>
 *   <li>On success, the exact cache is populated <em>before</em> removing the in-flight key, and a double-checked
 *       cache lookup inside {@link ConcurrentHashMap#compute} prevents any gap between removal and cache fill.</li>
 *   <li>If cache storage throws during {@link #complete}, the error is reported, the in-flight entry is still
 *       removed, and the already-aggregated completion is still published so leader and waiters never hang.</li>
 *   <li>One waiter cancelling (or timing out) never cancels the upstream call while at least one subscriber
 *       remains. Only when <em>all</em> subscribers (leader + waiters) cancel does the upstream execution get
 *       cancelled and the in-flight key get released.</li>
 *   <li>Cross-key capacity is enforced atomically via CAS ({@link #tryReserveSlot()}), so concurrent distinct keys
 *       can never exceed {@code maxKeys}; same-key waiters can still join an existing entry.</li>
 * </ul>
 */
final class RequestCoalescer {
    private static final Logger log = LoggerFactory.getLogger(RequestCoalescer.class);

    sealed interface AcquireResult permits CacheHit, Leader, Waiter, Bypassed {
    }

    record CacheHit(ObjectNode completion) implements AcquireResult {
    }

    record Leader(InFlight entry) implements AcquireResult {
    }

    record Waiter(InFlight entry) implements AcquireResult {
    }

    record Bypassed() implements AcquireResult {
    }

    static final class InFlight {
        final Sinks.One<ObjectNode> sink = Sinks.one();
        final AtomicInteger subscribers = new AtomicInteger(1);
        private final AtomicBoolean done = new AtomicBoolean();
        private final AtomicBoolean cancelled = new AtomicBoolean();
        private final AtomicReference<Disposable> upstreamDisposable = new AtomicReference<>();
        private volatile CacheStatus leaderStatus = CacheStatus.MISS;

        void setUpstreamDisposable(Disposable disposable) {
            if (cancelled.get()) {
                disposable.dispose();
                return;
            }
            if (!upstreamDisposable.compareAndSet(null, disposable)) {
                disposable.dispose();
                return;
            }
            if (cancelled.get()) {
                Disposable d = upstreamDisposable.getAndSet(null);
                if (d != null) d.dispose();
            }
        }

        void cancelUpstream() {
            if (cancelled.compareAndSet(false, true)) {
                Disposable d = upstreamDisposable.getAndSet(null);
                if (d != null) d.dispose();
            }
        }

        boolean markDone() {
            return done.compareAndSet(false, true);
        }

        boolean isDone() {
            return done.get();
        }

        void setLeaderStatus(CacheStatus status) {
            this.leaderStatus = status;
        }

        CacheStatus leaderStatus() {
            return leaderStatus;
        }

        /** Subscribes to the shared completion; timeout cancels only this subscriber, never the leader directly. */
        Mono<ObjectNode> await(Runnable onCancel, Duration timeout) {
            Mono<ObjectNode> mono = sink.asMono().doOnCancel(onCancel);
            return timeout != null && !timeout.isZero() && !timeout.isNegative() ? mono.timeout(timeout) : mono;
        }
    }

    private final ConcurrentHashMap<String, InFlight> inFlight = new ConcurrentHashMap<>();
    private final AtomicInteger activeKeys = new AtomicInteger();
    private final int maxKeys;

    RequestCoalescer(int maxKeys) {
        this.maxKeys = Math.max(1, maxKeys);
    }

    AcquireResult acquireOrJoin(String key, Supplier<ObjectNode> exactCacheCheck) {
        ObjectNode fastHit = exactCacheCheck.get();
        if (fastHit != null) return new CacheHit(fastHit);

        AtomicReference<AcquireResult> outcome = new AtomicReference<>();
        inFlight.compute(key, (k, existing) -> {
            if (existing != null) {
                existing.subscribers.incrementAndGet();
                outcome.set(new Waiter(existing));
                return existing;
            }
            // Re-check cache under the map bin lock to close the window after a prior leader filled & removed k.
            ObjectNode hit = exactCacheCheck.get();
            if (hit != null) {
                outcome.set(new CacheHit(hit));
                return null;
            }
            // Enforce global maxKeys atomically across distinct keys via CAS.
            if (!tryReserveSlot()) {
                outcome.set(new Bypassed());
                return null;
            }
            InFlight created = new InFlight();
            outcome.set(new Leader(created));
            return created;
        });
        return outcome.get();
    }

    private boolean tryReserveSlot() {
        while (true) {
            int cur = activeKeys.get();
            if (cur >= maxKeys) return false;
            if (activeKeys.compareAndSet(cur, cur + 1)) return true;
        }
    }

    /** Writes cache first, then removes the in-flight entry, then publishes the result to leader & waiters. */
    void complete(String key, InFlight entry, ObjectNode completion, Runnable storeInCache) {
        complete(key, entry, completion, storeInCache,
                err -> log.warn("failed to store coalesced completion for {}: {}", key, err.toString()));
    }

    /**
     * Completes an in-flight entry. Once completion ownership is claimed ({@code markDone}), every path guarantees
     * the in-flight entry is removed and a terminal signal is emitted to {@code entry.sink}. If cache storage
     * throws, the error is reported via {@code onStoreError} and the already-aggregated completion is still
     * delivered to leader and waiters.
     */
    void complete(String key, InFlight entry, ObjectNode completion, Runnable storeInCache,
                  Consumer<Throwable> onStoreError) {
        if (!entry.markDone()) return;
        try {
            if (storeInCache != null) {
                try {
                    storeInCache.run();
                } catch (Throwable storeErr) {
                    if (onStoreError != null) onStoreError.accept(storeErr);
                }
            }
        } finally {
            removeEntry(key, entry);
            if (completion != null) {
                entry.sink.tryEmitValue(completion);
            } else {
                entry.sink.tryEmitError(new IllegalStateException("null coalesced completion"));
            }
        }
    }

    /** Releases the in-flight key before publishing the error so subsequent callers can retry immediately. */
    void fail(String key, InFlight entry, Throwable error) {
        if (!entry.markDone()) return;
        try {
            removeEntry(key, entry);
        } finally {
            entry.sink.tryEmitError(error != null ? error : new IllegalStateException("coalesced execution failed"));
        }
    }

    /**
     * Called when an individual subscriber (leader HTTP client or a waiter) cancels or times out.
     * Cancels the upstream call and removes the key only when the last remaining subscriber leaves.
     */
    void onSubscriberCancelled(String key, InFlight entry) {
        AtomicBoolean cancelUpstream = new AtomicBoolean();
        inFlight.computeIfPresent(key, (k, current) -> {
            if (current != entry) return current;
            if (entry.subscribers.decrementAndGet() <= 0) {
                activeKeys.decrementAndGet();
                cancelUpstream.set(true);
                return null;
            }
            return current;
        });
        if (cancelUpstream.get()) {
            entry.markDone();
            entry.cancelUpstream();
        }
    }

    private void removeEntry(String key, InFlight entry) {
        inFlight.computeIfPresent(key, (k, current) -> {
            if (current != entry) return current;
            activeKeys.decrementAndGet();
            return null;
        });
    }

    int activeCount() {
        return activeKeys.get();
    }
}
