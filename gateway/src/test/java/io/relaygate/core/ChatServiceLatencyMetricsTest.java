package io.relaygate.core;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.micrometer.core.instrument.Timer;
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
import io.relaygate.usage.UsageEvent;
import io.relaygate.usage.UsageRecorder;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Verifies separate tracking of first_frame, first_content, first_tool_call, ttft (EWMA + usage_log.ttft_ms). */
class ChatServiceLatencyMetricsTest {

    private static final Tenant TENANT = new Tenant("t1", new Limits(10_000, 100));

    private static ChatRequest sampleRequest() {
        ObjectNode body = Json.object().put("model", "chat").put("stream", true);
        body.putArray("messages").addObject().put("role", "user").put("content", "hello");
        return ChatRequest.from(body);
    }

    private static ChatChunk roleChunk() {
        return ChatChunk.parse("{\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\","
                + "\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"\"},\"finish_reason\":null}]}");
    }

    private static ChatChunk contentChunk(String text, String finish) {
        String fr = finish == null ? "null" : "\"" + finish + "\"";
        return ChatChunk.parse("{\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\","
                + "\"choices\":[{\"index\":0,\"delta\":{\"content\":\"" + text + "\"},\"finish_reason\":" + fr + "}]}");
    }

    private static ChatChunk toolChunk(String finish) {
        String fr = finish == null ? "null" : "\"" + finish + "\"";
        return ChatChunk.parse("{\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\","
                + "\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"type\":\"function\","
                + "\"function\":{\"name\":\"lookup\",\"arguments\":\"{}\"}}]},\"finish_reason\":" + fr + "}]}");
    }

    private static ChatService buildService(List<DeploymentState> plan, ProviderAdapter adapter,
                                            UsageRecorder recorder, SimpleMeterRegistry meters) {
        ModelRouter router = mock(ModelRouter.class);
        when(router.plan("chat")).thenReturn(plan);
        ProviderRegistry providers = mock(ProviderRegistry.class);
        ProviderProps provider = new ProviderProps("p", ProviderType.OPENAI, "http://localhost", null, Map.of());
        when(providers.provider("p")).thenReturn(provider);
        when(providers.adapterFor(provider)).thenReturn(adapter);
        RateLimiter limiter = new LocalRateLimiter(new MutableClock(1000));

        ResponseCache cache = mock(ResponseCache.class);
        when(cache.lookup(anyString(), any(), any())).thenReturn(Mono.just(CacheLookup.SKIP));
        RelayGateProperties props = new RelayGateProperties(
                List.of(), List.of(), List.of(),
                new RateLimitProps("local", 64, true),
                null, null,
                new UpstreamProps(Duration.ofSeconds(1), Duration.ofSeconds(2), Duration.ofSeconds(2), 20, 3),
                null, null);
        return new ChatService(router, providers, limiter, cache, recorder,
                new GatewayMetrics(meters), new MutableClock(1000), props);
    }

    @Test
    void separatesFirstFrameFromDelayedFirstContentForMetricsEwmaAndUsage() {
        DeploymentState ds = new DeploymentState(new Deployment("chat/p/m", "chat", "p", "m", 1),
                new CircuitBreaker(10, 5, 0.5, 1000));
        ProviderAdapter adapter = (provider, model, req) -> Flux.concat(
                Mono.just(roleChunk()),
                Mono.delay(Duration.ofMillis(140)).thenReturn(contentChunk("Hello", "stop")));

        UsageRecorder recorder = mock(UsageRecorder.class);
        SimpleMeterRegistry meters = new SimpleMeterRegistry();
        ChatService svc = buildService(List.of(ds), adapter, recorder, meters);

        svc.chat(TENANT, sampleRequest(), CacheMode.BYPASS, "lat-content").block().chunks().collectList().block();

        Timer firstFrame = meters.find("relaygate.upstream.first_frame").tag("provider", "p").timer();
        Timer firstContent = meters.find("relaygate.upstream.first_content").tag("provider", "p").timer();
        Timer firstTool = meters.find("relaygate.upstream.first_tool_call").tag("provider", "p").timer();
        Timer ttft = meters.find("relaygate.upstream.ttft").tag("provider", "p").timer();

        assertThat(firstFrame).isNotNull();
        assertThat(firstContent).isNotNull();
        assertThat(firstTool).isNull();
        assertThat(ttft).isNotNull();

        double ffMs = firstFrame.totalTime(TimeUnit.MILLISECONDS);
        double fcMs = firstContent.totalTime(TimeUnit.MILLISECONDS);
        double ttftMs = ttft.totalTime(TimeUnit.MILLISECONDS);
        assertThat(fcMs - ffMs).as("first_content lags first_frame by ~140ms").isGreaterThanOrEqualTo(100.0);
        assertThat(ttftMs).isEqualTo(fcMs);
        assertThat(ds.ewmaTtftMillis()).as("routing EWMA tracks first output token, not empty role frame")
                .isGreaterThanOrEqualTo(120.0);

        ArgumentCaptor<UsageEvent> eventCap = ArgumentCaptor.forClass(UsageEvent.class);
        verify(recorder, timeout(2000)).record(eventCap.capture());
        assertThat(eventCap.getValue().ttftMillis()).isGreaterThanOrEqualTo(120L);
    }

    @Test
    void recordsFirstToolCallSeparatelyForPureToolResponses() {
        DeploymentState ds = new DeploymentState(new Deployment("chat/p/m", "chat", "p", "m", 1),
                new CircuitBreaker(10, 5, 0.5, 1000));
        ProviderAdapter adapter = (provider, model, req) -> Flux.concat(
                Mono.just(roleChunk()),
                Mono.delay(Duration.ofMillis(130)).thenReturn(toolChunk("tool_calls")));

        UsageRecorder recorder = mock(UsageRecorder.class);
        SimpleMeterRegistry meters = new SimpleMeterRegistry();
        ChatService svc = buildService(List.of(ds), adapter, recorder, meters);

        svc.chat(TENANT, sampleRequest(), CacheMode.BYPASS, "lat-tool").block().chunks().collectList().block();

        Timer firstFrame = meters.find("relaygate.upstream.first_frame").tag("provider", "p").timer();
        Timer firstContent = meters.find("relaygate.upstream.first_content").tag("provider", "p").timer();
        Timer firstTool = meters.find("relaygate.upstream.first_tool_call").tag("provider", "p").timer();
        Timer ttft = meters.find("relaygate.upstream.ttft").tag("provider", "p").timer();

        assertThat(firstFrame).isNotNull();
        assertThat(firstContent).as("pure tool response must not record first_content").isNull();
        assertThat(firstTool).isNotNull();
        assertThat(ttft).isNotNull();

        double ffMs = firstFrame.totalTime(TimeUnit.MILLISECONDS);
        double ftMs = firstTool.totalTime(TimeUnit.MILLISECONDS);
        assertThat(ftMs - ffMs).isGreaterThanOrEqualTo(90.0);
        assertThat(ttft.totalTime(TimeUnit.MILLISECONDS)).isEqualTo(ftMs);
        assertThat(ds.ewmaTtftMillis()).isGreaterThanOrEqualTo(100.0);

        ArgumentCaptor<UsageEvent> eventCap = ArgumentCaptor.forClass(UsageEvent.class);
        verify(recorder, timeout(2000)).record(eventCap.capture());
        assertThat(eventCap.getValue().ttftMillis()).isGreaterThanOrEqualTo(100L);
    }

    @Test
    void doesNotFailoverOrPolluteEwmaWhenErrorOccursAfterRoleFrame() {
        DeploymentState d1 = new DeploymentState(new Deployment("chat/p/m1", "chat", "p", "m1", 1),
                new CircuitBreaker(10, 5, 0.5, 1000));
        DeploymentState d2 = new DeploymentState(new Deployment("chat/p/m2", "chat", "p", "m2", 1),
                new CircuitBreaker(10, 5, 0.5, 1000));
        AtomicInteger calls = new AtomicInteger();
        ProviderAdapter adapter = (provider, model, req) -> Flux.defer(() -> {
            calls.incrementAndGet();
            return Flux.concat(Mono.just(roleChunk()), Flux.error(new UpstreamException(502, "cut after role")));
        });

        UsageRecorder recorder = mock(UsageRecorder.class);
        SimpleMeterRegistry meters = new SimpleMeterRegistry();
        ChatService svc = buildService(List.of(d1, d2), adapter, recorder, meters);

        assertThatThrownBy(() -> svc.chat(TENANT, sampleRequest(), CacheMode.BYPASS, "role-then-err")
                .block().chunks().collectList().block())
                .isInstanceOf(GatewayException.class);

        assertThat(calls.get()).as("must not failover after emitting a frame to the client").isEqualTo(1);
        assertThat(meters.find("relaygate.upstream.first_frame").tag("provider", "p").timer()).isNotNull();
        assertThat(meters.find("relaygate.upstream.first_content").tag("provider", "p").timer()).isNull();
        assertThat(meters.find("relaygate.upstream.ttft").tag("provider", "p").timer()).isNull();
        assertThat(d1.ewmaTtftMillis()).as("role-only failure must not pollute EWMA").isEqualTo(-1.0);

        ArgumentCaptor<UsageEvent> eventCap = ArgumentCaptor.forClass(UsageEvent.class);
        verify(recorder, timeout(2000)).record(eventCap.capture());
        assertThat(eventCap.getValue().ttftMillis()).isEqualTo(-1L);
    }
}
