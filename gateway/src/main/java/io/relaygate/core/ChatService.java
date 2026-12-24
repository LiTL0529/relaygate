package io.relaygate.core;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.netty.channel.ConnectTimeoutException;
import io.relaygate.auth.Tenant;
import io.relaygate.cache.CacheKeys;
import io.relaygate.cache.CacheLookup;
import io.relaygate.cache.CacheMode;
import io.relaygate.cache.CacheStatus;
import io.relaygate.cache.ResponseCache;
import io.relaygate.common.GatewayException;
import io.relaygate.common.UpstreamException;
import io.relaygate.config.RelayGateProperties;
import io.relaygate.config.RelayGateProperties.ExactCacheProps;
import io.relaygate.config.RelayGateProperties.ProviderProps;
import io.relaygate.metrics.GatewayMetrics;
import io.relaygate.protocol.ChatChunk;
import io.relaygate.protocol.ChatRequest;
import io.relaygate.protocol.ChunkAggregator;
import io.relaygate.protocol.CompletionReplayer;
import io.relaygate.protocol.TokenEstimator;
import io.relaygate.protocol.Usage;
import io.relaygate.provider.ProviderRegistry;
import io.relaygate.ratelimit.RateLimiter;
import io.relaygate.routing.DeploymentState;
import io.relaygate.routing.ModelRouter;
import io.relaygate.usage.UsageEvent;
import io.relaygate.usage.UsageRecorder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClientRequestException;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.SignalType;

import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * The request pipeline:
 * <pre>
 *   cache lookup -> plan deployments -> pre-deduct tokens -> try deployment #1 -> (fail before first chunk?) -> #2 ...
 *                                                         \-> stream chunks to client
 *   finally: settle tokens, record usage, metrics, store in cache
 * </pre>
 * Everything is lazy: nothing happens until the HTTP layer subscribes, and a client disconnect cancels the
 * subscription, which cancels the upstream call and still runs the "finally" step.
 */
@Service
public class ChatService {
    private static final Logger log = LoggerFactory.getLogger(ChatService.class);

    private final ModelRouter router;
    private final ProviderRegistry providers;
    private final RateLimiter limiter;
    private final ResponseCache cache;
    private final UsageRecorder usage;
    private final GatewayMetrics metrics;
    private final Clock clock;
    private final int defaultMaxTokens;
    private final int maxAttempts;
    private final Duration firstTokenTimeout;
    private final Duration coalesceTimeout;
    private final RequestCoalescer coalescer;

    public ChatService(ModelRouter router, ProviderRegistry providers, RateLimiter limiter, ResponseCache cache,
                       UsageRecorder usage, GatewayMetrics metrics, Clock clock, RelayGateProperties props) {
        this.router = router;
        this.providers = providers;
        this.limiter = limiter;
        this.cache = cache;
        this.usage = usage;
        this.metrics = metrics;
        this.clock = clock;
        this.defaultMaxTokens = props.rateLimit().defaultMaxTokens();
        this.maxAttempts = props.upstream().maxAttempts();
        this.firstTokenTimeout = props.upstream().firstTokenTimeout();
        ExactCacheProps exactProps = props.cache() == null ? null : props.cache().exact();
        int maxInFlight = exactProps == null || exactProps.maxInFlightKeys() <= 0 ? 1024 : exactProps.maxInFlightKeys();
        this.coalesceTimeout = exactProps == null || exactProps.coalesceTimeout() == null
                ? Duration.ofSeconds(120) : exactProps.coalesceTimeout();
        this.coalescer = new RequestCoalescer(maxInFlight);
        metrics.gauge("relaygate.coalesce.inflight", this.coalescer, RequestCoalescer::activeCount);
    }

    RequestCoalescer coalescer() {
        return coalescer;
    }

    public Mono<ChatResult> chat(Tenant tenant, ChatRequest req, CacheMode cacheMode, String requestId) {
        router.requireModel(req.model());
        return cache.lookup(tenant.id(), req, cacheMode).map(lookup -> {
            if (lookup.status() != CacheStatus.SKIP) metrics.cache(lookup.status().name());
            if (lookup.status().isHit()) {
                recordCacheHit(tenant, req, lookup, requestId);
                return new ChatResult(lookup.status(), Flux.fromIterable(CompletionReplayer.toChunks(lookup.completion())));
            }
            return new ChatResult(lookup.status(), upstream(tenant, req, lookup, requestId, true));
        });
    }

    /**
     * Non-stream completion path. Exact-cacheable requests with the same tenant and canonical exact key share a
     * single aggregated upstream execution via {@link RequestCoalescer}; streaming, bypass, and non-cacheable
     * requests remain independent.
     */
    public Mono<CompletionResult> chatCompletion(Tenant tenant, ChatRequest req, CacheMode cacheMode, String requestId) {
        router.requireModel(req.model());
        if (!cache.canExactCache(req, cacheMode)) {
            return directCompletion(tenant, req, cacheMode, requestId);
        }
        String exactKey = CacheKeys.exactKey(tenant.id(), req);
        return Mono.defer(() -> {
            long startNanos = System.nanoTime();
            RequestCoalescer.AcquireResult acquired = coalescer.acquireOrJoin(exactKey, () -> cache.getExactIfPresent(exactKey));
            if (acquired instanceof RequestCoalescer.CacheHit hit) {
                metrics.cache(CacheStatus.HIT.name());
                recordCacheHit(tenant, req, CacheStatus.HIT, requestId);
                return Mono.just(new CompletionResult(CacheStatus.HIT, hit.completion()));
            }
            if (acquired instanceof RequestCoalescer.Bypassed) {
                metrics.coalesceBypassed();
                log.debug("[{}] coalescer at capacity, bypassing for key {}", requestId, exactKey);
                return directCompletionAfterExactMiss(tenant, req, exactKey, requestId);
            }
            if (acquired instanceof RequestCoalescer.Waiter waiter) {
                return runCoalescedWaiter(tenant, req, exactKey, requestId, waiter.entry(), startNanos);
            }
            RequestCoalescer.Leader leader = (RequestCoalescer.Leader) acquired;
            return runCoalescedLeader(tenant, req, exactKey, requestId, leader.entry());
        });
    }

    private Mono<CompletionResult> directCompletion(Tenant tenant, ChatRequest req, CacheMode cacheMode, String requestId) {
        return cache.lookup(tenant.id(), req, cacheMode).flatMap(lookup -> {
            if (lookup.status() != CacheStatus.SKIP) metrics.cache(lookup.status().name());
            if (lookup.status().isHit()) {
                recordCacheHit(tenant, req, lookup, requestId);
                return Mono.just(new CompletionResult(lookup.status(), lookup.completion()));
            }
            return aggregateUpstream(tenant, req, lookup, requestId)
                    .map(c -> new CompletionResult(lookup.status(), c));
        });
    }

    private Mono<CompletionResult> directCompletionAfterExactMiss(Tenant tenant, ChatRequest req, String exactKey, String requestId) {
        return cache.lookupSemantic(tenant.id(), req, exactKey).flatMap(lookup -> {
            metrics.cache(lookup.status().name());
            if (lookup.status().isHit()) {
                recordCacheHit(tenant, req, lookup, requestId);
                return Mono.just(new CompletionResult(lookup.status(), lookup.completion()));
            }
            return aggregateUpstream(tenant, req, lookup, requestId)
                    .map(c -> new CompletionResult(lookup.status(), c));
        });
    }

    private Mono<ObjectNode> aggregateUpstream(Tenant tenant, ChatRequest req, CacheLookup lookup, String requestId) {
        ChunkAggregator agg = new ChunkAggregator();
        return upstream(tenant, req, lookup, requestId, false)
                .doOnNext(agg::accept)
                .then(Mono.fromSupplier(agg::toCompletion))
                .doOnNext(c -> {
                    if (lookup.storable()) cache.store(lookup, c);
                });
    }

    private Mono<CompletionResult> runCoalescedLeader(Tenant tenant, ChatRequest req, String exactKey,
                                                      String requestId, RequestCoalescer.InFlight entry) {
        Mono<ObjectNode> work = cache.lookupSemantic(tenant.id(), req, exactKey)
                .flatMap(lookup -> {
                    if (lookup.status().isHit()) {
                        entry.setLeaderStatus(lookup.status());
                        metrics.cache(lookup.status().name());
                        recordCacheHit(tenant, req, lookup, requestId);
                        coalescer.complete(exactKey, entry, lookup.completion(), () -> {});
                        return Mono.just(lookup.completion());
                    }
                    metrics.cache(CacheStatus.MISS.name());
                    ChunkAggregator agg = new ChunkAggregator();
                    return upstream(tenant, req, lookup, requestId, false)
                            .doOnNext(agg::accept)
                            .then(Mono.fromSupplier(agg::toCompletion))
                            .doOnNext(completion -> coalescer.complete(
                                    exactKey, entry, completion,
                                    () -> cache.store(lookup, completion),
                                    storeErr -> {
                                        log.warn("[{}] cache store failed after coalescing: {}", requestId, storeErr.toString());
                                        metrics.cacheStoreError();
                                    }));
                });

        Mono<ObjectNode> guarded = coalesceTimeout != null && !coalesceTimeout.isZero() && !coalesceTimeout.isNegative()
                ? work.timeout(coalesceTimeout) : work;
        Disposable d = guarded.subscribe(
                v -> {},
                err -> coalescer.fail(exactKey, entry, mapCoalesceError(err)),
                () -> {
                    if (!entry.isDone()) {
                        coalescer.fail(exactKey, entry, GatewayException.upstreamFailed(new IllegalStateException("empty completion")));
                    }
                });
        entry.setUpstreamDisposable(d);

        return entry.await(() -> coalescer.onSubscriberCancelled(exactKey, entry), coalesceTimeout)
                .onErrorMap(TimeoutException.class, GatewayException::upstreamFailed)
                .map(c -> new CompletionResult(entry.leaderStatus(), c.deepCopy()));
    }

    private Mono<CompletionResult> runCoalescedWaiter(Tenant tenant, ChatRequest req, String exactKey,
                                                      String requestId, RequestCoalescer.InFlight entry,
                                                      long startNanos) {
        return entry.await(() -> coalescer.onSubscriberCancelled(exactKey, entry), coalesceTimeout)
                .onErrorMap(TimeoutException.class, GatewayException::upstreamFailed)
                .doFinally(sig -> {
                    String status = switch (sig) {
                        case ON_COMPLETE -> "OK";
                        case CANCEL -> "CANCELLED";
                        default -> "ERROR";
                    };
                    long latencyNanos = System.nanoTime() - startNanos;
                    if ("OK".equals(status)) metrics.cache(CacheStatus.COALESCED.name());
                    usage.record(new UsageEvent(clock.millis(), requestId, tenant.id(), req.model(), null, null,
                            0, 0, 0, latencyNanos / 1_000_000, status, CacheStatus.COALESCED.name(), false));
                    metrics.request(req.model(), status, latencyNanos);
                })
                .map(c -> new CompletionResult(CacheStatus.COALESCED, c.deepCopy()));
    }

    private static Throwable mapCoalesceError(Throwable err) {
        return err instanceof GatewayException ? err : GatewayException.upstreamFailed(err);
    }

    private Flux<ChatChunk> upstream(Tenant tenant, ChatRequest req, CacheLookup lookup, String requestId, boolean cacheInFinish) {
        return Flux.defer(() -> {
            List<DeploymentState> plan = router.plan(req.model());

            // Pre-deduct: prompt estimate + the most the completion can cost. Clamped to the bucket size so a
            // single huge request can still go through when the bucket is full.
            long prompt = TokenEstimator.estimatePrompt(req);
            long reserve = prompt + req.maxTokens().orElse(defaultMaxTokens);
            if (tenant.limits().tpm() > 0) reserve = Math.min(reserve, tenant.limits().tpm());
            RequestState st = new RequestState(requestId, prompt, reserve, cacheInFinish && lookup.storable());

            return limiter.acquire(tenant.id(), tenant.limits(), reserve).flatMapMany(decision -> {
                if (!decision.allowed()) {
                    metrics.rateLimited(tenant.id());
                    return Flux.error(GatewayException.rateLimited(decision.retryAfterMillis()));
                }
                metrics.requestStarted();
                return attempt(plan, 0, req, st, null)
                        .doOnNext(st::onChunk)
                        .doFinally(sig -> finish(tenant, req, lookup, st, sig));
            });
        });
    }

    /**
     * Tries deployments in order. A deployment may be skipped (breaker refuses) or fail; we move on to the next one
     * only if nothing has been sent to the client yet - after the first chunk, switching upstream would splice two
     * different answers into one response, so mid-stream errors are surfaced instead.
     */
    private Flux<ChatChunk> attempt(List<DeploymentState> plan, int from, ChatRequest req, RequestState st, Throwable last) {
        int i = from;
        while (i < plan.size() && i < maxAttempts && !plan.get(i).breaker().tryAcquire(clock.millis())) i++;
        if (i >= plan.size() || i >= maxAttempts) {
            return Flux.error(last != null ? GatewayException.upstreamFailed(last) : GatewayException.noHealthyUpstream(req.model()));
        }
        final int idx = i;
        DeploymentState ds = plan.get(i);
        ProviderProps provider = providers.provider(ds.deployment().providerId());
        AtomicBoolean emitted = new AtomicBoolean();
        long start = System.nanoTime();

        return providers.adapterFor(provider).stream(provider, ds.deployment().model(), req)
                // One timer per request, for the first token only. The inter-chunk idle timeout is enforced by
                // Netty's read-timeout handler on the upstream connection (see GatewayConfig): a Reactor timer per
                // chunk would schedule and cancel tens of thousands of tasks per second on the parallel scheduler.
                .timeout(Mono.delay(firstTokenTimeout), c -> Mono.never())
                .doOnSubscribe(s -> ds.inflight().incrementAndGet())
                .doOnNext(c -> {
                    if (emitted.compareAndSet(false, true)) {
                        long ttft = System.nanoTime() - start;
                        ds.recordTtft(ttft);
                        metrics.ttft(provider.id(), ttft);
                        st.onFirstChunk(ds, ttft);
                    }
                })
                .doOnComplete(() -> ds.onSuccess(clock.millis()))
                .doOnError(e -> {
                    if (countsAgainstUpstream(e)) {
                        ds.onFailure(clock.millis());
                        metrics.upstreamError(provider.id(), reason(e));
                    } else {
                        ds.breaker().onIgnored();
                    }
                })
                .doOnCancel(() -> ds.breaker().onIgnored())
                .doFinally(s -> ds.inflight().decrementAndGet())
                .onErrorResume(e -> {
                    if (!emitted.get() && countsAgainstUpstream(e)) {
                        log.warn("[{}] {} failed before first token ({}), failing over", st.requestId, ds.deployment().id(), reason(e));
                        metrics.failover(ds.deployment().id());
                        return attempt(plan, idx + 1, req, st, e);
                    }
                    return Flux.error(GatewayException.upstreamFailed(e));
                });
    }

    /** Errors that say "this deployment is unhealthy" - they trip the breaker and allow failover. */
    static boolean countsAgainstUpstream(Throwable e) {
        if (e instanceof UpstreamException ue) return !ue.isClientError();
        return e instanceof TimeoutException
                || e instanceof WebClientRequestException
                || e instanceof ConnectTimeoutException
                || e instanceof IOException
                || e.getCause() instanceof IOException;
    }

    static String reason(Throwable e) {
        if (e instanceof UpstreamException ue) return "http_" + ue.status();
        if (e instanceof TimeoutException) return "timeout";
        if (e instanceof WebClientRequestException) return "connect";
        return e.getClass().getSimpleName();
    }

    private void finish(Tenant tenant, ChatRequest req, CacheLookup lookup, RequestState st, SignalType sig) {
        metrics.requestFinished();
        String status = switch (sig) {
            case ON_COMPLETE -> "OK";
            case CANCEL -> "CANCELLED";
            default -> "ERROR";
        };
        long billable = st.billableTokens();
        long delta = billable - st.reserved;
        if (delta != 0) {
            limiter.adjust(tenant.id(), tenant.limits(), delta)
                    .subscribe(null, e -> log.warn("[{}] settle failed: {}", st.requestId, e.toString()));
        }

        Usage u = st.usage;
        long promptTokens = u != null ? u.promptTokens() : (st.anyChunk ? st.estimatedPrompt : 0);
        long completionTokens = u != null ? u.completionTokens() : st.completionCounter.tokens();
        long latencyNanos = System.nanoTime() - st.startNanos;
        DeploymentState d = st.servedBy;
        usage.record(new UsageEvent(clock.millis(), st.requestId, tenant.id(), req.model(),
                d == null ? null : d.deployment().providerId(), d == null ? null : d.deployment().model(),
                promptTokens, completionTokens,
                st.ttftNanos < 0 ? -1 : st.ttftNanos / 1_000_000, latencyNanos / 1_000_000,
                status, lookup.status().name(), u == null));
        metrics.request(req.model(), status, latencyNanos);
        metrics.tokens(tenant.id(), promptTokens, completionTokens);

        if ("OK".equals(status) && st.aggregator != null) {
            cache.store(lookup, st.aggregator.toCompletion());
        }
    }

    private void recordCacheHit(Tenant tenant, ChatRequest req, CacheLookup lookup, String requestId) {
        recordCacheHit(tenant, req, lookup.status(), requestId);
    }

    private void recordCacheHit(Tenant tenant, ChatRequest req, CacheStatus status, String requestId) {
        // cache hits cost no upstream tokens: recorded for analytics, billed as zero
        usage.record(new UsageEvent(clock.millis(), requestId, tenant.id(), req.model(), null, null,
                0, 0, 0, 0, "OK", status.name(), false));
    }
}
