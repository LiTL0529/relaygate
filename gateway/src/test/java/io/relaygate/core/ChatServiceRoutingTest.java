package io.relaygate.core;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.relaygate.MutableClock;
import io.relaygate.auth.Tenant;
import io.relaygate.cache.CacheLookup;
import io.relaygate.cache.CacheMode;
import io.relaygate.cache.ResponseCache;
import io.relaygate.common.GatewayException;
import io.relaygate.common.Json;
import io.relaygate.common.UpstreamException;
import io.relaygate.config.ProviderType;
import io.relaygate.config.RelayGateProperties;
import io.relaygate.config.RelayGateProperties.ProviderProps;
import io.relaygate.config.RelayGateProperties.RateLimitProps;
import io.relaygate.config.RelayGateProperties.UpstreamProps;
import io.relaygate.metrics.GatewayMetrics;
import io.relaygate.protocol.ChatChunk;
import io.relaygate.protocol.ChatRequest;
import io.relaygate.provider.ProviderAdapter;
import io.relaygate.provider.ProviderRegistry;
import io.relaygate.ratelimit.LocalRateLimiter;
import io.relaygate.ratelimit.Limits;
import io.relaygate.ratelimit.RateLimiter;
import io.relaygate.routing.CircuitBreaker;
import io.relaygate.routing.Deployment;
import io.relaygate.routing.DeploymentState;
import io.relaygate.routing.ModelRouter;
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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Deterministic tests for retry budget, skipped open breakers, failover metrics, and half-open probe isolation. */
class ChatServiceRoutingTest {

    private static final Tenant TENANT = new Tenant("t1", new Limits(10_000, 100));

    private static ChatRequest sampleRequest() {
        ObjectNode body = Json.object().put("model", "chat").put("stream", true);
        body.putArray("messages").addObject().put("role", "user").put("content", "hello");
        return ChatRequest.from(body);
    }

    private static ChatChunk okChunk(String text) {
        return ChatChunk.parse("{\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\","
                + "\"choices\":[{\"index\":0,\"delta\":{\"content\":\"" + text + "\"},\"finish_reason\":\"stop\"}]}");
    }

    private static DeploymentState deployment(String model, int minCalls, long openMillis) {
        return new DeploymentState(new Deployment("chat/p/" + model, "chat", "p", model, 1),
                new CircuitBreaker(10, minCalls, 1.0, openMillis));
    }

    private static void tripBreaker(DeploymentState ds, long now) {
        CircuitBreaker.Permit p = ds.breaker().tryAcquire(now).orElseThrow();
        ds.onFailure(p, now);
    }

    private static ChatService newService(List<DeploymentState> plan, ProviderAdapter adapter,
                                          RateLimiter limiter, SimpleMeterRegistry meterRegistry,
                                          MutableClock clock, int maxAttempts) {
        ModelRouter router = mock(ModelRouter.class);
        when(router.plan("chat")).thenReturn(plan);
        ProviderRegistry providers = mock(ProviderRegistry.class);
        ProviderProps provider = new ProviderProps("p", ProviderType.OPENAI, "http://localhost", null, Map.of());
        when(providers.provider("p")).thenReturn(provider);
        when(providers.adapterFor(provider)).thenReturn(adapter);
        ResponseCache cache = mock(ResponseCache.class);
        when(cache.lookup(anyString(), any(), any())).thenReturn(Mono.just(CacheLookup.SKIP));
        RelayGateProperties props = new RelayGateProperties(
                List.of(), List.of(), List.of(),
                new RateLimitProps("local", 64, true),
                null, null,
                new UpstreamProps(Duration.ofSeconds(1), Duration.ofSeconds(2), Duration.ofSeconds(2), 20, maxAttempts),
                null, null);
        return new ChatService(router, providers, limiter, cache, mock(UsageRecorder.class),
                new GatewayMetrics(meterRegistry), clock, props);
    }

    private static double totalFailovers(SimpleMeterRegistry meters) {
        return meters.find("relaygate.failover").counters().stream()
                .mapToDouble(c -> c.count())
                .sum();
    }

    @Test
    void skippedOpenBreakersDoNotConsumeRetryBudget() {
        MutableClock clock = new MutableClock(100);
        List<DeploymentState> plan = new ArrayList<>();
        for (int i = 0; i < 5; i++) plan.add(deployment("m" + i, 1, 1000));

        List<String> called = new ArrayList<>();
        ProviderAdapter adapter = (provider, model, req) -> Flux.defer(() -> {
            called.add(model);
            return Flux.just(okChunk("ok-" + model));
        });

        // A stale plan can still reference nodes whose breakers have since opened.
        for (int i = 0; i < 3; i++) tripBreaker(plan.get(i), clock.millis());
        RateLimiter limiter = new LocalRateLimiter(clock);

        SimpleMeterRegistry meters = new SimpleMeterRegistry();
        ChatService svc = newService(plan, adapter, limiter, meters, clock, 3);

        ChatChunk chunk = svc.chat(TENANT, sampleRequest(), CacheMode.BYPASS, "r1")
                .block().chunks().blockLast();

        assertThat(chunk).isNotNull();
        assertThat(chunk.deltaText()).isEqualTo("ok-m3");
        assertThat(called).containsExactly("m3");
        assertThat(totalFailovers(meters)).as("skipping open breakers before first call is not a failover").isZero();
    }

    @Test
    void stopsAfterMaxRealAttemptsAndPreservesLastErrorWithoutOvercountingFailover() {
        MutableClock clock = new MutableClock(100);
        List<DeploymentState> plan = new ArrayList<>();
        for (int i = 0; i < 5; i++) plan.add(deployment("m" + i, 5, 1000));

        List<String> called = new ArrayList<>();
        ProviderAdapter adapter = (provider, model, req) -> Flux.defer(() -> {
            called.add(model);
            return Flux.error(new UpstreamException(503, "boom-" + model));
        });

        SimpleMeterRegistry meters = new SimpleMeterRegistry();
        ChatService svc = newService(plan, adapter, new LocalRateLimiter(clock), meters, clock, 3);

        assertThatThrownBy(() -> svc.chat(TENANT, sampleRequest(), CacheMode.BYPASS, "r2")
                .block().chunks().collectList().block())
                .isInstanceOf(GatewayException.class)
                .satisfies(e -> {
                    GatewayException ge = (GatewayException) e;
                    assertThat(ge.status()).isEqualTo(502);
                    assertThat(ge.getMessage()).contains("boom-m2");
                });

        assertThat(called).containsExactly("m0", "m1", "m2");
        assertThat(totalFailovers(meters)).as("only transitions entering a next call count as failover").isEqualTo(2.0);
    }

    @Test
    void preservesLastEffectiveErrorWhenRemainingCandidatesAreOpen() {
        MutableClock clock = new MutableClock(100);
        List<DeploymentState> plan = new ArrayList<>();
        for (int i = 0; i < 3; i++) plan.add(deployment("m" + i, 1, 1000));
        tripBreaker(plan.get(1), clock.millis());
        tripBreaker(plan.get(2), clock.millis());

        List<String> called = new ArrayList<>();
        ProviderAdapter adapter = (provider, model, req) -> Flux.defer(() -> {
            called.add(model);
            return Flux.error(new UpstreamException(500, "primary-down"));
        });

        SimpleMeterRegistry meters = new SimpleMeterRegistry();
        ChatService svc = newService(plan, adapter, new LocalRateLimiter(clock), meters, clock, 3);

        assertThatThrownBy(() -> svc.chat(TENANT, sampleRequest(), CacheMode.BYPASS, "r3")
                .block().chunks().collectList().block())
                .isInstanceOf(GatewayException.class)
                .satisfies(e -> {
                    GatewayException ge = (GatewayException) e;
                    assertThat(ge.status()).isEqualTo(502);
                    assertThat(ge.getMessage()).contains("primary-down");
                });

        assertThat(called).containsExactly("m0");
        assertThat(totalFailovers(meters)).as("no next candidate was entered").isZero();
    }

    @Test
    void oldInFlightRequestDoesNotPerturbHalfOpenProbeInChatService() {
        for (String oldOutcome : List.of("cancel", "complete", "error")) {
            MutableClock clock = new MutableClock(0);
            DeploymentState ds = deployment("m0", 1, 100);
            List<DeploymentState> plan = List.of(ds);

            AtomicInteger seq = new AtomicInteger();
            Sinks.Many<ChatChunk> reqA = Sinks.many().unicast().onBackpressureBuffer();
            Sinks.Many<ChatChunk> reqC = Sinks.many().unicast().onBackpressureBuffer();

            ProviderAdapter adapter = (provider, model, req) -> switch (seq.incrementAndGet()) {
                case 1 -> reqA.asFlux(); // old request A admitted while CLOSED
                case 2 -> Flux.error(new UpstreamException(500, "trip")); // request B trips breaker
                case 3 -> reqC.asFlux(); // request C acquires HALF_OPEN probe
                default -> Flux.just(okChunk("unexpected"));
            };

            SimpleMeterRegistry meters = new SimpleMeterRegistry();
            ChatService svc = newService(plan, adapter, new LocalRateLimiter(clock), meters, clock, 3);

            // Start A in CLOSED state.
            AtomicReference<Throwable> errA = new AtomicReference<>();
            Disposable subA = svc.chat(TENANT, sampleRequest(), CacheMode.BYPASS, "a-" + oldOutcome)
                    .flatMapMany(ChatResult::chunks)
                    .subscribe(c -> {}, errA::set);

            // B fails and opens the breaker at t=2.
            clock.advance(2);
            assertThatThrownBy(() -> svc.chat(TENANT, sampleRequest(), CacheMode.BYPASS, "b-" + oldOutcome)
                    .block().chunks().collectList().block()).isInstanceOf(GatewayException.class);
            assertThat(ds.breaker().state()).isEqualTo(CircuitBreaker.State.OPEN);

            // After cooldown at t=102, C claims the single HALF_OPEN probe.
            clock.advance(100);
            AtomicReference<Throwable> errC = new AtomicReference<>();
            List<ChatChunk> chunksC = new ArrayList<>();
            Disposable subC = svc.chat(TENANT, sampleRequest(), CacheMode.BYPASS, "c-" + oldOutcome)
                    .flatMapMany(ChatResult::chunks)
                    .subscribe(chunksC::add, errC::set);
            assertThat(ds.breaker().state()).isEqualTo(CircuitBreaker.State.HALF_OPEN);

            // Now old request A ends while probe C is still running.
            clock.advance(2);
            switch (oldOutcome) {
                case "cancel" -> subA.dispose();
                case "complete" -> {
                    reqA.tryEmitNext(okChunk("late-a"));
                    reqA.tryEmitComplete();
                }
                case "error" -> reqA.tryEmitError(new UpstreamException(502, "late-err"));
            }

            // Breaker must remain HALF_OPEN and reject a concurrent second probe D.
            assertThat(ds.breaker().state()).as("state after old %s", oldOutcome).isEqualTo(CircuitBreaker.State.HALF_OPEN);
            assertThatThrownBy(() -> svc.chat(TENANT, sampleRequest(), CacheMode.BYPASS, "d-" + oldOutcome)
                    .block().chunks().collectList().block())
                    .isInstanceOf(GatewayException.class)
                    .satisfies(e -> assertThat(((GatewayException) e).status()).isEqualTo(503));
            assertThat(seq.get()).as("second probe D must not reach upstream").isEqualTo(3);

            // Probe C completes -> closes breaker.
            clock.advance(2);
            reqC.tryEmitNext(okChunk("probe-ok"));
            reqC.tryEmitComplete();
            assertThat(errC.get()).isNull();
            assertThat(chunksC).hasSize(1);
            assertThat(ds.breaker().state()).isEqualTo(CircuitBreaker.State.CLOSED);
            subC.dispose();
        }
    }

    @Test
    void halfOpenProbeCancelReleasesSlotAndFailureReopensInChatService() {
        MutableClock clock = new MutableClock(0);
        DeploymentState ds = deployment("m0", 1, 100);
        List<DeploymentState> plan = List.of(ds);

        AtomicInteger seq = new AtomicInteger();
        Sinks.Many<ChatChunk> probe1 = Sinks.many().unicast().onBackpressureBuffer();
        ProviderAdapter adapter = (provider, model, req) -> switch (seq.incrementAndGet()) {
            case 1 -> Flux.error(new UpstreamException(500, "trip"));
            case 2 -> probe1.asFlux();
            case 3 -> Flux.error(new UpstreamException(502, "probe2-fail"));
            default -> Flux.just(okChunk("recovered"));
        };

        SimpleMeterRegistry meters = new SimpleMeterRegistry();
        ChatService svc = newService(plan, adapter, new LocalRateLimiter(clock), meters, clock, 3);

        // Trip breaker at t=0.
        assertThatThrownBy(() -> svc.chat(TENANT, sampleRequest(), CacheMode.BYPASS, "trip")
                .block().chunks().collectList().block()).isInstanceOf(GatewayException.class);
        assertThat(ds.breaker().state()).isEqualTo(CircuitBreaker.State.OPEN);

        // Probe 1 starts at t=100, then client cancels -> releases probe slot while staying HALF_OPEN.
        clock.advance(100);
        Disposable sub1 = svc.chat(TENANT, sampleRequest(), CacheMode.BYPASS, "probe1")
                .flatMapMany(ChatResult::chunks)
                .subscribe();
        assertThat(ds.breaker().state()).isEqualTo(CircuitBreaker.State.HALF_OPEN);
        sub1.dispose();
        assertThat(ds.breaker().state()).isEqualTo(CircuitBreaker.State.HALF_OPEN);

        // Probe 2 is allowed and fails -> reopens breaker until t=201.
        clock.advance(1);
        assertThatThrownBy(() -> svc.chat(TENANT, sampleRequest(), CacheMode.BYPASS, "probe2")
                .block().chunks().collectList().block()).isInstanceOf(GatewayException.class);
        assertThat(ds.breaker().state()).isEqualTo(CircuitBreaker.State.OPEN);

        // Still rejected during reopen cooldown.
        clock.advance(50);
        assertThatThrownBy(() -> svc.chat(TENANT, sampleRequest(), CacheMode.BYPASS, "cooldown")
                .block().chunks().collectList().block())
                .isInstanceOf(GatewayException.class)
                .satisfies(e -> assertThat(((GatewayException) e).status()).isEqualTo(503));

        // After cooldown, probe 3 succeeds -> CLOSED.
        clock.advance(50);
        ChatChunk recovered = svc.chat(TENANT, sampleRequest(), CacheMode.BYPASS, "probe3")
                .block().chunks().blockLast();
        assertThat(recovered.deltaText()).isEqualTo("recovered");
        assertThat(ds.breaker().state()).isEqualTo(CircuitBreaker.State.CLOSED);
    }
}
