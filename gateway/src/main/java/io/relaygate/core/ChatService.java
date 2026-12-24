package io.relaygate.core;

import io.netty.channel.ConnectTimeoutException;
import io.relaygate.auth.Tenant;
import io.relaygate.cache.CacheLookup;
import io.relaygate.cache.CacheMode;
import io.relaygate.cache.CacheStatus;
import io.relaygate.cache.ResponseCache;
import io.relaygate.common.GatewayException;
import io.relaygate.common.UpstreamException;
import io.relaygate.config.RelayGateProperties;
import io.relaygate.config.RelayGateProperties.ProviderProps;
import io.relaygate.metrics.GatewayMetrics;
import io.relaygate.protocol.ChatChunk;
import io.relaygate.protocol.ChatRequest;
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
 *   RPM check -> cache lookup -> plan deployments -> reserve TPM -> try deployment #1 -> (fail before first chunk?) -> #2 ...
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
    }

    public Mono<ChatResult> chat(Tenant tenant, ChatRequest req, CacheMode cacheMode, String requestId) {
        router.requireModel(req.model());
        return checkEntryRpm(tenant).then(Mono.defer(() -> cache.lookup(tenant.id(), req, cacheMode).map(lookup -> {
            if (lookup.status() != CacheStatus.SKIP) metrics.cache(lookup.status().name());
            if (lookup.status().isHit()) {
                recordCacheHit(tenant, req, lookup, requestId);
                return new ChatResult(lookup.status(), Flux.fromIterable(CompletionReplayer.toChunks(lookup.completion())));
            }
            return new ChatResult(lookup.status(), upstream(tenant, req, lookup, requestId));
        })));
    }

    private Mono<Void> checkEntryRpm(Tenant tenant) {
        return limiter.acquireRequest(tenant.id(), tenant.limits()).flatMap(decision -> {
            if (!decision.allowed()) {
                metrics.rateLimited(tenant.id(), "rpm");
                return Mono.error(GatewayException.rateLimited(decision.retryAfterMillis()));
            }
            return Mono.empty();
        });
    }

    private Flux<ChatChunk> upstream(Tenant tenant, ChatRequest req, CacheLookup lookup, String requestId) {
        return Flux.defer(() -> {
            List<DeploymentState> plan = router.plan(req.model());

            // Pre-deduct: prompt estimate + the most the completion can cost. Clamped to the bucket size so a
            // single huge request can still go through when the bucket is full.
            long prompt = TokenEstimator.estimatePrompt(req);
            long reserve = prompt + req.maxTokens().orElse(defaultMaxTokens);
            if (tenant.limits().tpm() > 0) reserve = Math.min(reserve, tenant.limits().tpm());

            return limiter.acquireTokens(tenant.id(), tenant.limits(), reserve).flatMapMany(decision -> {
                if (!decision.allowed()) {
                    metrics.rateLimited(tenant.id(), "tpm");
                    return Flux.error(GatewayException.rateLimited(decision.retryAfterMillis()));
                }
                RequestState st = new RequestState(requestId, prompt, decision, lookup.storable());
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
        limiter.settleTokens(tenant.id(), tenant.limits(), st.tokenDecision, billable)
                .subscribe(null, e -> {
                    log.warn("[{}] settle failed: {}", st.requestId, e.toString());
                    metrics.rateLimitSettleFailed(tenant.id());
                });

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
        // cache hits cost no upstream tokens: recorded for analytics, billed as zero
        usage.record(new UsageEvent(clock.millis(), requestId, tenant.id(), req.model(), null, null,
                0, 0, 0, 0, "OK", lookup.status().name(), false));
    }
}
