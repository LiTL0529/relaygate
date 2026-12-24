package io.relaygate;

import com.fasterxml.jackson.databind.JsonNode;
import io.relaygate.common.Json;
import io.relaygate.routing.DeploymentState;
import io.relaygate.routing.ModelRouter;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.reactive.AutoConfigureWebTestClient;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.EntityExchangeResult;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.netty.http.client.HttpClient;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureWebTestClient(timeout = "20s")
@ActiveProfiles("test")
class GatewayIntegrationTest {
    static final FakeUpstream A = new FakeUpstream();
    static final FakeUpstream B = new FakeUpstream();

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry r) {
        r.add("fake.a.url", A::url);
        r.add("fake.b.url", B::url);
    }

    @AfterAll
    static void stop() {
        A.close();
        B.close();
    }

    @Autowired
    WebTestClient web;
    @Autowired
    JdbcTemplate jdbc;
    @Autowired
    ModelRouter router;
    @LocalServerPort
    int port;

    @BeforeEach
    void reset() {
        A.reset();
        B.reset();
    }

    private WebTestClient.RequestHeadersSpec<?> post(String key, String body, String requestId) {
        return web.post().uri("/v1/chat/completions")
                .header("Authorization", "Bearer " + key)
                .header("X-Request-Id", requestId)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(body);
    }

    private static String body(String model, boolean stream, String prompt, String extra) {
        return "{\"model\":\"" + model + "\",\"stream\":" + stream + (extra == null ? "" : "," + extra)
                + ",\"messages\":[{\"role\":\"system\",\"content\":\"be brief\"},{\"role\":\"user\",\"content\":\"" + prompt + "\"}]}";
    }

    private List<String> streamData(String key, String body, String requestId) {
        return post(key, body, requestId).accept(MediaType.TEXT_EVENT_STREAM).exchange()
                .expectStatus().isOk()
                .expectHeader().contentTypeCompatibleWith(MediaType.TEXT_EVENT_STREAM)
                .returnResult(String.class).getResponseBody().collectList().block();
    }

    private static String concatContent(List<String> data) {
        StringBuilder sb = new StringBuilder();
        for (String d : data) {
            if (d.equals("[DONE]")) continue;
            JsonNode c = Json.read(d).path("choices").path(0).path("delta").path("content");
            if (c.isTextual()) sb.append(c.asText());
        }
        return sb.toString();
    }

    private String usageStatus(String requestId) {
        await().atMost(Duration.ofSeconds(5)).until(() ->
                jdbc.queryForObject("SELECT COUNT(*) FROM usage_log WHERE request_id = ?", Long.class, requestId) > 0);
        return jdbc.queryForObject("SELECT status FROM usage_log WHERE request_id = ?", String.class, requestId);
    }

    // ------------------------------------------------------------------------------------------------

    @Test
    void streamsChunksAndRecordsUpstreamUsage() {
        String rid = UUID.randomUUID().toString();
        List<String> data = streamData("sk-test", body("only-a", true, "hi", null), rid);

        assertThat(data.get(data.size() - 1)).isEqualTo("[DONE]");
        assertThat(concatContent(data)).isEqualTo(FakeUpstream.CONTENT);
        assertThat(data).as("usage-only chunk is hidden unless the client asked for it")
                .noneMatch(d -> d.contains("\"usage\""));
        assertThat(Json.read(A.lastBody).path("stream_options").path("include_usage").asBoolean())
                .as("gateway always asks upstream for usage").isTrue();

        assertThat(usageStatus(rid)).isEqualTo("OK");
        var row = jdbc.queryForMap("SELECT prompt_tokens, completion_tokens, estimated FROM usage_log WHERE request_id = ?", rid);
        assertThat(row.get("PROMPT_TOKENS")).isEqualTo(11L);
        assertThat(row.get("COMPLETION_TOKENS")).isEqualTo(7L);
        assertThat(row.get("ESTIMATED")).isEqualTo(false);
    }

    /**
     * Regression test: the adapter used to cancel the upstream body on [DONE] (takeWhile), which made reactor-netty
     * close the connection instead of pooling it - one TCP handshake per request and thousands of TIME_WAIT sockets
     * under load.
     */
    @Test
    void reusesUpstreamConnectionsAcrossRequests() {
        streamData("sk-test", body("only-a", true, "warm up", null), UUID.randomUUID().toString());
        int before = A.connections.get();
        for (int i = 0; i < 10; i++) {
            streamData("sk-test", body("only-a", true, "reuse " + i, null), UUID.randomUUID().toString());
        }
        assertThat(A.connections.get() - before).as("new upstream TCP connections").isZero();
    }

    @Test
    void cleanHttpEofWithoutProtocolTerminatorIsAnErrorAndNeverCached() {
        A.mode = FakeUpstream.Mode.TRUNCATED;
        for (String alias : List.of("only-a", "claude")) {
            String prompt = UUID.randomUUID().toString();
            String rid = UUID.randomUUID().toString();
            var data = streamData("sk-test", body(alias, true, prompt, "\"temperature\":0"), rid);
            assertThat(concatContent(data)).isEqualTo(FakeUpstream.CONTENT);
            assertThat(data).doesNotContain("[DONE]");
            assertThat(Json.read(data.getLast()).at("/error/code").asText()).isEqualTo("upstream_failed");
            assertThat(usageStatus(rid)).isEqualTo("ERROR");
            post("sk-test", body(alias, false, prompt, "\"temperature\":0"), UUID.randomUUID().toString())
                    .exchange().expectStatus().isEqualTo(502);
        }
        assertThat(A.hits.get()).isEqualTo(4);
    }

    @Test
    void emptyStreamOrBareTerminatorNeverLooksSuccessful() {
        for (var mode : List.of(FakeUpstream.Mode.EMPTY, FakeUpstream.Mode.DONE_ONLY)) {
            A.mode = mode;
            post("sk-test", body("only-a", true, "empty", null), UUID.randomUUID().toString())
                    .exchange().expectStatus().isEqualTo(502);
        }
    }

    @Test
    void truncatedStreamCountsAsDeploymentFailureAndNeverFailsOverAfterFirstFrame() {
        A.mode = FakeUpstream.Mode.TRUNCATED;
        B.mode = FakeUpstream.Mode.TRUNCATED;
        long beforeFailures = router.all().stream()
                .filter(d -> d.deployment().alias().equals("chat"))
                .mapToLong(DeploymentState::failures).sum();

        String rid = UUID.randomUUID().toString();
        var data = streamData("sk-test", body("chat", true, "midstream-cut", null), rid);
        assertThat(concatContent(data)).isEqualTo(FakeUpstream.CONTENT);
        assertThat(data).doesNotContain("[DONE]");
        assertThat(Json.read(data.getLast()).at("/error/code").asText()).isEqualTo("upstream_failed");
        assertThat(A.hits.get() + B.hits.get()).as("must not failover after emitting chunks").isEqualTo(1);
        assertThat(usageStatus(rid)).isEqualTo("ERROR");

        long afterFailures = router.all().stream()
                .filter(d -> d.deployment().alias().equals("chat"))
                .mapToLong(DeploymentState::failures).sum();
        assertThat(afterFailures - beforeFailures).as("truncated stream counts against deployment failures").isEqualTo(1);
    }

    @Test
    void includesUsageChunkWhenRequested() {
        List<String> data = streamData("sk-test", body("only-a", true, "hi", "\"stream_options\":{\"include_usage\":true}"), UUID.randomUUID().toString());
        assertThat(data.get(data.size() - 2)).contains("\"total_tokens\":18");
    }

    @Test
    void nonStreamRequestIsAggregated() {
        EntityExchangeResult<byte[]> r = post("sk-test", body("only-a", false, "hi", null), UUID.randomUUID().toString())
                .exchange().expectStatus().isOk().expectBody().returnResult();
        JsonNode json = Json.read(new String(r.getResponseBody()));
        assertThat(json.get("object").asText()).isEqualTo("chat.completion");
        assertThat(json.at("/choices/0/message/content").asText()).isEqualTo(FakeUpstream.CONTENT);
        assertThat(json.at("/choices/0/finish_reason").asText()).isEqualTo("stop");
        assertThat(json.at("/usage/total_tokens").asLong()).isEqualTo(18);
    }

    @Test
    void aggregatesToolCalls() {
        A.mode = FakeUpstream.Mode.TOOL_CALL;
        EntityExchangeResult<byte[]> r = post("sk-test", body("only-a", false, "call a tool", null), UUID.randomUUID().toString())
                .exchange().expectStatus().isOk().expectBody().returnResult();
        JsonNode json = Json.read(new String(r.getResponseBody()));
        assertThat(json.at("/choices/0/message/tool_calls/0/function/name").asText()).isEqualTo("lookup");
        assertThat(json.at("/choices/0/message/tool_calls/0/function/arguments").asText()).isEqualTo("{\"id\":7}");
        assertThat(json.at("/choices/0/finish_reason").asText()).isEqualTo("tool_calls");
    }

    @Test
    void failsOverToHealthyDeploymentBeforeFirstToken() {
        A.mode = FakeUpstream.Mode.ERROR_500;
        for (int i = 0; i < 6; i++) {
            List<String> data = streamData("sk-test", body("chat", true, "failover " + i, null), UUID.randomUUID().toString());
            assertThat(concatContent(data)).isEqualTo(FakeUpstream.CONTENT);
        }
        assertThat(B.hits.get()).isEqualTo(6);
        assertThat(A.hits.get()).as("A was tried first at least once (random order)").isGreaterThan(0);
    }

    @Test
    void failsOverWhenFirstTokenTimesOut() {
        B.mode = FakeUpstream.Mode.HANG;
        for (int i = 0; i < 3; i++) {
            List<String> data = streamData("sk-test", body("chat", true, "slow " + i, null), UUID.randomUUID().toString());
            assertThat(concatContent(data)).isEqualTo(FakeUpstream.CONTENT);
        }
    }

    @Test
    void allDeploymentsDownReturns502BeforeCommittingTheStream() {
        A.mode = FakeUpstream.Mode.ERROR_500;
        B.mode = FakeUpstream.Mode.ERROR_500;
        post("sk-test", body("chat", true, "down", null), UUID.randomUUID().toString()).exchange()
                .expectStatus().isEqualTo(502)
                .expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_JSON)
                .expectBody().jsonPath("$.error.type").isEqualTo("upstream_error");
        assertThat(A.hits.get() + B.hits.get()).isEqualTo(2);
    }

    @Test
    void clientErrorIsNotRetriedOnOtherDeployments() {
        A.mode = FakeUpstream.Mode.ERROR_400;
        B.mode = FakeUpstream.Mode.ERROR_400;
        post("sk-test", body("chat", false, "bad", null), UUID.randomUUID().toString()).exchange()
                .expectStatus().isEqualTo(400)
                .expectBody().jsonPath("$.error.code").isEqualTo("upstream_rejected");
        assertThat(A.hits.get() + B.hits.get()).isEqualTo(1);
    }

    @Test
    void translatesAnthropicUpstream() {
        List<String> data = streamData("sk-test", body("claude", true, "hi", "\"stream_options\":{\"include_usage\":true}"), UUID.randomUUID().toString());
        assertThat(concatContent(data)).isEqualTo(FakeUpstream.CONTENT);
        assertThat(data.get(data.size() - 2)).contains("\"prompt_tokens\":13").contains("\"completion_tokens\":5");
        JsonNode sent = Json.read(A.lastBody);
        assertThat(sent.get("system").asText()).isEqualTo("be brief");
        assertThat(sent.get("max_tokens").asInt()).isPositive();
        assertThat(sent.get("messages")).hasSize(1);
    }

    @Test
    void requestRateLimitReturns429WithRetryAfter() {
        for (int i = 0; i < 2; i++) {
            post("sk-tiny", body("only-a", false, "rl " + i, null), UUID.randomUUID().toString()).exchange().expectStatus().isOk();
        }
        post("sk-tiny", body("only-a", false, "rl 3", null), UUID.randomUUID().toString()).exchange()
                .expectStatus().isEqualTo(429)
                .expectHeader().exists("Retry-After")
                .expectBody().jsonPath("$.error.code").isEqualTo("rate_limit_exceeded");
        assertThat(A.hits.get()).isEqualTo(2);
    }

    @Test
    void exactCacheServesRepeatedDeterministicRequests() {
        String b = body("only-a", false, "exact cache " + UUID.randomUUID(), "\"temperature\":0");
        post("sk-test", b, UUID.randomUUID().toString()).exchange().expectStatus().isOk().expectHeader().valueEquals("X-RelayGate-Cache", "MISS");
        await().atMost(Duration.ofSeconds(2)).untilAsserted(() ->
                post("sk-test", b, UUID.randomUUID().toString()).exchange().expectHeader().valueEquals("X-RelayGate-Cache", "HIT"));
        assertThat(A.hits.get()).isEqualTo(1);

        // a cached answer can be replayed as a stream too
        String streamBody = b.replace("\"stream\":false", "\"stream\":true");
        List<String> data = streamData("sk-test", streamBody, UUID.randomUUID().toString());
        assertThat(concatContent(data)).isEqualTo(FakeUpstream.CONTENT);
        assertThat(A.hits.get()).isEqualTo(1);

        // other tenants never see it
        post("sk-other", b, UUID.randomUUID().toString()).exchange().expectHeader().valueEquals("X-RelayGate-Cache", "MISS");
    }

    @Test
    void semanticCacheMatchesParaphrasedQuestion() {
        String tag = Long.toString(System.nanoTime(), 36).replaceAll("[0-9]", "q");
        post("sk-test", body("only-a", false, "what is the capital city of france " + tag, "\"temperature\":0"), UUID.randomUUID().toString())
                .exchange().expectHeader().valueEquals("X-RelayGate-Cache", "MISS");
        await().atMost(Duration.ofSeconds(2)).untilAsserted(() ->
                post("sk-test", body("only-a", false, "What is the capital city of France? " + tag, "\"temperature\":0"), UUID.randomUUID().toString())
                        .exchange().expectHeader().valueEquals("X-RelayGate-Cache", "SEMANTIC_HIT"));
        assertThat(A.hits.get()).isEqualTo(1);
    }

    @Test
    void clientDisconnectCancelsUpstreamAndIsBilledByEstimate() {
        A.chunkDelay = Duration.ofMillis(100);
        A.repeat = 20;
        String rid = UUID.randomUUID().toString();
        List<String> got = HttpClient.create()
                .headers(h -> h.add("Authorization", "Bearer sk-test").add("X-Request-Id", rid).add("Content-Type", "application/json"))
                .post().uri("http://localhost:" + port + "/v1/chat/completions")
                .send((req, out) -> out.sendString(reactor.core.publisher.Mono.just(body("only-a", true, "long answer", null))))
                .responseContent().asString()
                .take(3)
                .collectList().block(Duration.ofSeconds(10));
        assertThat(got).isNotEmpty();
        assertThat(usageStatus(rid)).isEqualTo("CANCELLED");
        Boolean estimated = jdbc.queryForObject("SELECT estimated FROM usage_log WHERE request_id = ?", Boolean.class, rid);
        assertThat(estimated).isTrue();
    }

    @Test
    void rejectsUnknownKeyAndModel() {
        post("sk-wrong", body("chat", false, "x", null), "r1").exchange()
                .expectStatus().isUnauthorized().expectBody().jsonPath("$.error.type").isEqualTo("authentication_error");
        post("sk-test", body("nope", false, "x", null), "r2").exchange()
                .expectStatus().isNotFound().expectBody().jsonPath("$.error.code").isEqualTo("model_not_found");
        web.post().uri("/v1/chat/completions").header("Authorization", "Bearer sk-test")
                .contentType(MediaType.APPLICATION_JSON).bodyValue("{\"model\":\"chat\"}").exchange()
                .expectStatus().isBadRequest();
    }

    @Test
    void adminEndpointsRequireAdminKey() {
        web.get().uri("/admin/deployments").exchange().expectStatus().isUnauthorized();
        web.get().uri("/admin/deployments").header("Authorization", "Bearer test-admin").exchange()
                .expectStatus().isOk().expectBody().jsonPath("$[0].breaker").isEqualTo("CLOSED");
        web.get().uri("/v1/models").header("Authorization", "Bearer sk-test").exchange()
                .expectStatus().isOk().expectBody().jsonPath("$.data[0].id").isEqualTo("chat");
    }

}
