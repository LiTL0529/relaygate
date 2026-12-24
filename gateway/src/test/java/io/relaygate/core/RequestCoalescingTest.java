package io.relaygate.core;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.relaygate.MutableClock;
import io.relaygate.auth.Tenant;
import io.relaygate.cache.CacheMode;
import io.relaygate.cache.CacheStatus;
import io.relaygate.cache.ResponseCache;
import io.relaygate.common.GatewayException;
import io.relaygate.common.Json;
import io.relaygate.common.UpstreamException;
import io.relaygate.config.ProviderType;
import io.relaygate.config.RelayGateProperties;
import io.relaygate.config.RelayGateProperties.CacheProps;
import io.relaygate.config.RelayGateProperties.ExactCacheProps;
import io.relaygate.config.RelayGateProperties.ProviderProps;
import io.relaygate.config.RelayGateProperties.RateLimitProps;
import io.relaygate.config.RelayGateProperties.SemanticCacheProps;
import io.relaygate.config.RelayGateProperties.UpstreamProps;
import io.relaygate.metrics.GatewayMetrics;
import io.relaygate.protocol.ChatChunk;
import io.relaygate.protocol.ChatRequest;
import io.relaygate.provider.ProviderAdapter;
import io.relaygate.provider.ProviderRegistry;
import io.relaygate.ratelimit.Decision;
import io.relaygate.ratelimit.Limits;
import io.relaygate.ratelimit.RateLimiter;
import io.relaygate.routing.CircuitBreaker;
import io.relaygate.routing.Deployment;
import io.relaygate.routing.DeploymentState;
import io.relaygate.routing.ModelRouter;
import io.relaygate.usage.UsageEvent;
import io.relaygate.usage.UsageRecorder;
import org.junit.jupiter.api.Test;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Tests non-stream exact-key request coalescing (singleflight) invariants, concurrency, cancellation, and overload. */
class RequestCoalescingTest {

    private static final Tenant TENANT_A = new Tenant("t-a", new Limits(100_000, 1000));
    private static final Tenant TENANT_B = new Tenant("t-b", new Limits(100_000, 1000));

    private static ChatRequest nonStreamReq(String prompt, Double temperature) {
        ObjectNode body = Json.object().put("model", "chat").put("stream", false);
        if (temperature != null) body.put("temperature", temperature);
        body.putArray("messages").addObject().put("role", "user").put("content", prompt);
        return ChatRequest.from(body);
    }

    private static ChatRequest streamReq(String prompt) {
        ObjectNode body = Json.object().put("model", "chat").put("stream", true).put("temperature", 0);
        body.putArray("messages").addObject().put("role", "user").put("content", prompt);
        return ChatRequest.from(body);
    }

    private static List<ChatChunk> answerChunks(String text) {
        return List.of(
                ChatChunk.parse("{\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\","
                        + "\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"\"},\"finish_reason\":null}]}"),
                ChatChunk.parse("{\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\","
                        + "\"choices\":[{\"index\":0,\"delta\":{\"content\":\"" + text + "\"},\"finish_reason\":null}]}"),
                ChatChunk.parse("{\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\","
                        + "\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}"),
                ChatChunk.parse("{\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\","
                        + "\"choices\":[],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":5,\"total_tokens\":15}}"));
    }

    private record Harness(ChatService service, ResponseCache cache, SimpleMeterRegistry meters,
                           List<UsageEvent> events, AtomicInteger acquireCalls, AtomicInteger adjustCalls) {
    }

    private static Harness createHarness(ProviderAdapter adapter, int maxInFlightKeys, Duration coalesceTimeout) {
        ModelRouter router = mock(ModelRouter.class);
        DeploymentState ds = new DeploymentState(new Deployment("chat/p/m", "chat", "p", "m", 1),
                new CircuitBreaker(10, 5, 0.5, 1000));
        when(router.plan("chat")).thenReturn(List.of(ds));

        ProviderRegistry providers = mock(ProviderRegistry.class);
        ProviderProps provider = new ProviderProps("p", ProviderType.OPENAI, "http://localhost", null, Map.of());
        when(providers.provider("p")).thenReturn(provider);
        when(providers.adapterFor(provider)).thenReturn(adapter);

        AtomicInteger acquireCalls = new AtomicInteger();
        AtomicInteger adjustCalls = new AtomicInteger();
        RateLimiter limiter = mock(RateLimiter.class);
        when(limiter.acquire(anyString(), any(), anyLong())).thenAnswer(inv -> {
            acquireCalls.incrementAndGet();
            return Mono.just(Decision.ALLOWED);
        });
        when(limiter.adjust(anyString(), any(), anyLong())).thenAnswer(inv -> {
            adjustCalls.incrementAndGet();
            return Mono.empty();
        });

        ExactCacheProps exactProps = new ExactCacheProps(true, Duration.ofMinutes(10), 1000, maxInFlightKeys, coalesceTimeout);
        SemanticCacheProps semProps = new SemanticCacheProps(false, 0.92, null, null, Duration.ofMinutes(10), 100, Duration.ofSeconds(1));
        CacheProps cacheProps = new CacheProps(exactProps, semProps);
        ResponseCache cache = new ResponseCache(cacheProps, null, null);

        List<UsageEvent> events = new CopyOnWriteArrayList<>();
        UsageRecorder recorder = mock(UsageRecorder.class);
        doAnswer(inv -> {
            events.add(inv.getArgument(0));
            return null;
        }).when(recorder).record(any());

        SimpleMeterRegistry meters = new SimpleMeterRegistry();
        RelayGateProperties props = new RelayGateProperties(
                List.of(), List.of(), List.of(),
                new RateLimitProps("local", 64, true),
                cacheProps, null,
                new UpstreamProps(Duration.ofSeconds(1), Duration.ofSeconds(5), Duration.ofSeconds(5), 50, 3),
                null, null);

        ChatService svc = new ChatService(router, providers, limiter, cache, recorder,
                new GatewayMetrics(meters), new MutableClock(1_000_000), props);
        return new Harness(svc, cache, meters, events, acquireCalls, adjustCalls);
    }

    @Test
    void tenOverlappingIdenticalColdRequestsCallUpstreamOnceAndWarmHitsZero() throws Exception {
        int workers = 10;
        AtomicInteger upstreamCalls = new AtomicInteger();
        CountDownLatch leaderStarted = new CountDownLatch(1);
        Sinks.Many<ChatChunk> gate = Sinks.many().unicast().onBackpressureBuffer();

        ProviderAdapter adapter = (provider, model, req) -> Flux.defer(() -> {
            upstreamCalls.incrementAndGet();
            leaderStarted.countDown();
            return gate.asFlux();
        });

        Harness h = createHarness(adapter, 100, Duration.ofSeconds(10));
        ChatRequest req = nonStreamReq("same-prompt", 0.0);

        // Launch 10 threads behind a CyclicBarrier so all 10 overlap while the single upstream call is held open.
        CyclicBarrier barrier = new CyclicBarrier(workers);
        ExecutorService pool = Executors.newFixedThreadPool(workers);
        try {
            List<Future<CompletionResult>> futures = new ArrayList<>();
            for (int i = 0; i < workers; i++) {
                String rid = "req-" + i;
                futures.add(pool.submit(() -> {
                    barrier.await(5, TimeUnit.SECONDS);
                    return h.service().chatCompletion(TENANT_A, req, CacheMode.DEFAULT, rid).block(Duration.ofSeconds(5));
                }));
            }
            assertThat(leaderStarted.await(5, TimeUnit.SECONDS)).isTrue();
            // Wait until all 9 waiters have joined the single in-flight entry (activeCount == 1).
            long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
            while (System.nanoTime() < deadline) {
                // Give waiters a moment to join the single in-flight key before releasing upstream.
                Thread.sleep(20);
                if (h.service().coalescer().activeCount() == 1 && h.acquireCalls().get() == 1) {
                    Thread.sleep(80);
                    break;
                }
            }
            for (ChatChunk c : answerChunks("coalesced-answer")) gate.tryEmitNext(c);
            gate.tryEmitComplete();

            List<CompletionResult> results = new ArrayList<>();
            for (Future<CompletionResult> f : futures) results.add(f.get(5, TimeUnit.SECONDS));

            assertThat(upstreamCalls.get()).as("exactly 1 upstream call for 10 overlapping cold requests").isEqualTo(1);
            assertThat(h.acquireCalls().get()).as("TPM pre-deduction runs once for the single executor").isEqualTo(1);
            assertThat(h.adjustCalls().get()).as("TPM settlement runs once for the single executor").isEqualTo(1);
            assertThat(h.service().coalescer().activeCount()).as("in-flight map cleaned up").isZero();

            long misses = results.stream().filter(r -> r.cacheStatus() == CacheStatus.MISS).count();
            long coalesced = results.stream().filter(r -> r.cacheStatus() == CacheStatus.COALESCED).count();
            assertThat(misses).isEqualTo(1);
            assertThat(coalesced).isEqualTo(workers - 1);
            assertThat(results).allSatisfy(r ->
                    assertThat(r.completion().at("/choices/0/message/content").asText()).isEqualTo("coalesced-answer"));

            // Every request keeps its own requestId; waiters record 0 upstream tokens with COALESCED.
            assertThat(h.events()).hasSize(workers);
            assertThat(h.events().stream().map(UsageEvent::requestId).distinct().count()).isEqualTo(workers);
            long leaderEvents = h.events().stream().filter(e -> "MISS".equals(e.cacheStatus()) && e.promptTokens() == 10 && e.completionTokens() == 5).count();
            long waiterEvents = h.events().stream().filter(e -> "COALESCED".equals(e.cacheStatus()) && e.promptTokens() == 0 && e.completionTokens() == 0).count();
            assertThat(leaderEvents).isEqualTo(1);
            assertThat(waiterEvents).isEqualTo(workers - 1);

            // Distinct Prometheus counters for MISS vs COALESCED vs HIT.
            assertThat(h.meters().find("relaygate.cache").tag("result", "MISS").counter().count()).isEqualTo(1.0);
            assertThat(h.meters().find("relaygate.cache").tag("result", "COALESCED").counter().count()).isEqualTo(workers - 1);

            // Second round (warm cache): 10 HITs, 0 new upstream calls.
            for (int i = 0; i < workers; i++) {
                CompletionResult warm = h.service().chatCompletion(TENANT_A, req, CacheMode.DEFAULT, "warm-" + i).block();
                assertThat(warm.cacheStatus()).isEqualTo(CacheStatus.HIT);
                assertThat(warm.completion().at("/choices/0/message/content").asText()).isEqualTo("coalesced-answer");
            }
            assertThat(upstreamCalls.get()).as("warm cache triggers 0 upstream calls").isEqualTo(1);
            assertThat(h.meters().find("relaygate.cache").tag("result", "HIT").counter().count()).isEqualTo(workers);
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void doesNotCoalesceAcrossTenantsDifferentKeysStreamingBypassOrNonDeterministic() throws Exception {
        AtomicInteger upstreamCalls = new AtomicInteger();
        ProviderAdapter adapter = (provider, model, req) -> Flux.defer(() -> {
            int n = upstreamCalls.incrementAndGet();
            return Flux.fromIterable(answerChunks("ans-" + n)).delayElements(Duration.ofMillis(20));
        });

        Harness h = createHarness(adapter, 100, Duration.ofSeconds(10));

        // 1. Different tenants with identical prompt -> 2 upstream calls.
        ChatRequest samePrompt = nonStreamReq("tenant-isolation", 0.0);
        var pairTenants = Mono.zip(
                h.service().chatCompletion(TENANT_A, samePrompt, CacheMode.DEFAULT, "ta"),
                h.service().chatCompletion(TENANT_B, samePrompt, CacheMode.DEFAULT, "tb")).block();
        assertThat(pairTenants.getT1().cacheStatus()).isEqualTo(CacheStatus.MISS);
        assertThat(pairTenants.getT2().cacheStatus()).isEqualTo(CacheStatus.MISS);
        assertThat(upstreamCalls.get()).isEqualTo(2);

        // 2. Different prompts for same tenant -> 2 upstream calls.
        var pairKeys = Mono.zip(
                h.service().chatCompletion(TENANT_A, nonStreamReq("key-1", 0.0), CacheMode.DEFAULT, "k1"),
                h.service().chatCompletion(TENANT_A, nonStreamReq("key-2", 0.0), CacheMode.DEFAULT, "k2")).block();
        assertThat(pairKeys.getT1().cacheStatus()).isEqualTo(CacheStatus.MISS);
        assertThat(pairKeys.getT2().cacheStatus()).isEqualTo(CacheStatus.MISS);
        assertThat(upstreamCalls.get()).isEqualTo(4);

        // 3. Bypass header -> independent calls.
        ChatRequest bypassReq = nonStreamReq("bypass-me", 0.0);
        var pairBypass = Mono.zip(
                h.service().chatCompletion(TENANT_A, bypassReq, CacheMode.BYPASS, "b1"),
                h.service().chatCompletion(TENANT_A, bypassReq, CacheMode.BYPASS, "b2")).block();
        assertThat(pairBypass.getT1().cacheStatus()).isEqualTo(CacheStatus.SKIP);
        assertThat(pairBypass.getT2().cacheStatus()).isEqualTo(CacheStatus.SKIP);
        assertThat(upstreamCalls.get()).isEqualTo(6);

        // 4. Default non-cacheable (temperature > 0) -> independent calls.
        ChatRequest sampled = nonStreamReq("sampled", 0.7);
        var pairSampled = Mono.zip(
                h.service().chatCompletion(TENANT_A, sampled, CacheMode.DEFAULT, "s1"),
                h.service().chatCompletion(TENANT_A, sampled, CacheMode.DEFAULT, "s2")).block();
        assertThat(pairSampled.getT1().cacheStatus()).isEqualTo(CacheStatus.SKIP);
        assertThat(pairSampled.getT2().cacheStatus()).isEqualTo(CacheStatus.SKIP);
        assertThat(upstreamCalls.get()).isEqualTo(8);

        // 5. Streaming requests -> remain independent (never coalesced).
        ChatRequest stream = streamReq("stream-only");
        var s1 = h.service().chat(TENANT_A, stream, CacheMode.DEFAULT, "st1").flatMapMany(ChatResult::chunks).collectList();
        var s2 = h.service().chat(TENANT_A, stream, CacheMode.DEFAULT, "st2").flatMapMany(ChatResult::chunks).collectList();
        Mono.zip(s1, s2).block();
        assertThat(upstreamCalls.get()).isEqualTo(10);
        assertThat(h.service().coalescer().activeCount()).isZero();
    }

    @Test
    void failureAndTimeoutReleaseInFlightKeySoSubsequentRetrySucceeds() {
        AtomicInteger calls = new AtomicInteger();
        ProviderAdapter adapter = (provider, model, req) -> Flux.defer(() -> switch (calls.incrementAndGet()) {
            case 1 -> Flux.error(new UpstreamException(500, "first-fail"));
            case 2 -> Flux.never(); // triggers coalesce timeout
            default -> Flux.fromIterable(answerChunks("recovered"));
        });

        Harness h = createHarness(adapter, 100, Duration.ofMillis(180));
        ChatRequest req = nonStreamReq("retry-after-fail", 0.0);

        // 1. Upstream failure releases key immediately.
        assertThatThrownBy(() -> h.service().chatCompletion(TENANT_A, req, CacheMode.DEFAULT, "f1").block())
                .isInstanceOf(GatewayException.class);
        assertThat(h.service().coalescer().activeCount()).isZero();

        // 2. Timeout releases key and fails caller.
        assertThatThrownBy(() -> h.service().chatCompletion(TENANT_A, req, CacheMode.DEFAULT, "t1").block())
                .isInstanceOf(GatewayException.class);
        assertThat(h.service().coalescer().activeCount()).isZero();

        // 3. Subsequent retry succeeds and populates cache.
        CompletionResult ok = h.service().chatCompletion(TENANT_A, req, CacheMode.DEFAULT, "ok1").block();
        assertThat(ok.cacheStatus()).isEqualTo(CacheStatus.MISS);
        assertThat(ok.completion().at("/choices/0/message/content").asText()).isEqualTo("recovered");
        assertThat(h.service().coalescer().activeCount()).isZero();

        CompletionResult hit = h.service().chatCompletion(TENANT_A, req, CacheMode.DEFAULT, "ok2").block();
        assertThat(hit.cacheStatus()).isEqualTo(CacheStatus.HIT);
        assertThat(calls.get()).isEqualTo(3);
    }

    @Test
    void oneWaiterCancellingDoesNotAffectOthersWhileAllCancellingCancelsUpstream() throws Exception {
        AtomicBoolean upstreamCancelled = new AtomicBoolean();
        Sinks.Many<ChatChunk> gate1 = Sinks.many().unicast().onBackpressureBuffer();
        Sinks.Many<ChatChunk> gate2 = Sinks.many().unicast().onBackpressureBuffer();
        AtomicInteger calls = new AtomicInteger();

        ProviderAdapter adapter = (provider, model, req) -> Flux.defer(() -> {
            int n = calls.incrementAndGet();
            return (n == 1 ? gate1 : gate2).asFlux().doOnCancel(() -> upstreamCancelled.set(true));
        });

        Harness h = createHarness(adapter, 100, Duration.ofSeconds(10));

        // Scenario A: leader + 2 waiters; waiter #1 cancels -> leader and waiter #2 still receive result.
        ChatRequest reqA = nonStreamReq("cancel-one-waiter", 0.0);
        AtomicReference<CompletionResult> leaderRes = new AtomicReference<>();
        AtomicReference<CompletionResult> waiter2Res = new AtomicReference<>();
        Disposable leaderSub = h.service().chatCompletion(TENANT_A, reqA, CacheMode.DEFAULT, "l1").subscribe(leaderRes::set);
        Disposable waiter1Sub = h.service().chatCompletion(TENANT_A, reqA, CacheMode.DEFAULT, "w1").subscribe();
        Disposable waiter2Sub = h.service().chatCompletion(TENANT_A, reqA, CacheMode.DEFAULT, "w2").subscribe(waiter2Res::set);

        assertThat(h.service().coalescer().activeCount()).isEqualTo(1);
        waiter1Sub.dispose(); // cancels only waiter #1
        assertThat(upstreamCancelled.get()).as("cancelling one waiter must not cancel upstream").isFalse();
        assertThat(h.service().coalescer().activeCount()).isEqualTo(1);

        for (ChatChunk c : answerChunks("still-delivered")) gate1.tryEmitNext(c);
        gate1.tryEmitComplete();

        assertThat(leaderRes.get()).isNotNull();
        assertThat(leaderRes.get().cacheStatus()).isEqualTo(CacheStatus.MISS);
        assertThat(waiter2Res.get()).isNotNull();
        assertThat(waiter2Res.get().cacheStatus()).isEqualTo(CacheStatus.COALESCED);
        assertThat(h.service().coalescer().activeCount()).isZero();
        leaderSub.dispose();
        waiter2Sub.dispose();

        // Scenario B: all subscribers (leader + waiter) cancel -> upstream is cancelled and key cleaned up.
        upstreamCancelled.set(false);
        ChatRequest reqB = nonStreamReq("cancel-all", 0.0);
        Disposable l2 = h.service().chatCompletion(TENANT_A, reqB, CacheMode.DEFAULT, "l2").subscribe();
        Disposable w3 = h.service().chatCompletion(TENANT_A, reqB, CacheMode.DEFAULT, "w3").subscribe();
        assertThat(h.service().coalescer().activeCount()).isEqualTo(1);

        l2.dispose();
        assertThat(upstreamCancelled.get()).as("waiter still active, upstream keeps running").isFalse();
        w3.dispose();
        assertThat(upstreamCancelled.get()).as("last subscriber cancelled -> upstream cancelled").isTrue();
        assertThat(h.service().coalescer().activeCount()).as("in-flight key removed after all cancelled").isZero();
    }

    @Test
    void overCapacityInFlightKeysBypassCoalescingGracefully() {
        Sinks.Many<ChatChunk> held = Sinks.many().unicast().onBackpressureBuffer();
        AtomicInteger calls = new AtomicInteger();
        ProviderAdapter adapter = (provider, model, req) -> Flux.defer(() -> {
            int n = calls.incrementAndGet();
            return n == 1 ? held.asFlux() : Flux.fromIterable(answerChunks("direct-" + n));
        });

        // Cap in-flight coalescing keys at 1.
        Harness h = createHarness(adapter, 1, Duration.ofSeconds(10));
        Disposable heldSub = h.service().chatCompletion(TENANT_A, nonStreamReq("held-key", 0.0), CacheMode.DEFAULT, "held")
                .subscribe();
        assertThat(h.service().coalescer().activeCount()).isEqualTo(1);

        // Second distinct key hits capacity -> bypasses coalescing and still succeeds directly.
        CompletionResult res = h.service().chatCompletion(TENANT_A, nonStreamReq("overflow-key", 0.0), CacheMode.DEFAULT, "over")
                .block();
        assertThat(res.cacheStatus()).isEqualTo(CacheStatus.MISS);
        assertThat(res.completion().at("/choices/0/message/content").asText()).isEqualTo("direct-2");
        assertThat(h.meters().find("relaygate.coalesce.bypassed").counter().count()).isEqualTo(1.0);

        heldSub.dispose();
        assertThat(h.service().coalescer().activeCount()).isZero();
    }

    @Test
    void concurrentDistinctKeysNeverExceedMaxKeysWhileSameKeyCanStillJoin() throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(8);
        try {
            for (int round = 0; round < 500; round++) {
                RequestCoalescer coalescer = new RequestCoalescer(1);
                CyclicBarrier gate = new CyclicBarrier(8);
                List<Future<RequestCoalescer.AcquireResult>> futures = new ArrayList<>();
                for (int k = 0; k < 8; k++) {
                    String key = "distinct-" + k;
                    futures.add(pool.submit(() -> {
                        gate.await(5, TimeUnit.SECONDS);
                        return coalescer.acquireOrJoin(key, () -> null);
                    }));
                }
                int leaders = 0;
                int bypassed = 0;
                String winnerKey = null;
                for (int k = 0; k < 8; k++) {
                    RequestCoalescer.AcquireResult res = futures.get(k).get(5, TimeUnit.SECONDS);
                    if (res instanceof RequestCoalescer.Leader) {
                        leaders++;
                        winnerKey = "distinct-" + k;
                    } else if (res instanceof RequestCoalescer.Bypassed) {
                        bypassed++;
                    }
                }
                assertThat(leaders).isEqualTo(1);
                assertThat(bypassed).isEqualTo(7);
                assertThat(coalescer.activeCount()).isEqualTo(1);
                // Even at maxKeys=1, a same-key waiter can still join the active entry.
                assertThat(coalescer.acquireOrJoin(winnerKey, () -> null)).isInstanceOf(RequestCoalescer.Waiter.class);
            }
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void cacheStoreFailureStillDeliversAggregatedCompletionAndCleansUpForNextRequest() throws Exception {
        RequestCoalescer coalescer = new RequestCoalescer(2);
        RequestCoalescer.InFlight entry = ((RequestCoalescer.Leader) coalescer.acquireOrJoin("k", () -> null)).entry();
        RequestCoalescer.InFlight waiter = ((RequestCoalescer.Waiter) coalescer.acquireOrJoin("k", () -> null)).entry();

        var leaderFuture = entry.await(() -> coalescer.onSubscriberCancelled("k", entry), Duration.ofSeconds(2)).toFuture();
        var waiterFuture = waiter.await(() -> coalescer.onSubscriberCancelled("k", waiter), Duration.ofSeconds(2)).toFuture();

        AtomicInteger storeErrors = new AtomicInteger();
        ObjectNode answer = Json.object().put("ok", true);
        coalescer.complete("k", entry, answer,
                () -> { throw new IllegalStateException("cache unavailable"); },
                err -> storeErrors.incrementAndGet());

        assertThat(storeErrors.get()).isEqualTo(1);
        assertThat(entry.isDone()).isTrue();
        assertThat(coalescer.activeCount()).isZero();
        assertThat(leaderFuture.get(1, TimeUnit.SECONDS)).isEqualTo(answer);
        assertThat(waiterFuture.get(1, TimeUnit.SECONDS)).isEqualTo(answer);

        // Next request for the same key can become a fresh leader because cache write failed and key was removed.
        assertThat(coalescer.acquireOrJoin("k", () -> null)).isInstanceOf(RequestCoalescer.Leader.class);
    }
}
