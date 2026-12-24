package io.relaygate.loadgen;

import com.fasterxml.jackson.databind.JsonNode;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.OutputStream;
import java.io.StringReader;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

class LoadGenTest {

    private static LoadGen.Config streamConfig(String url) {
        return new LoadGen.Config(url, "sk-test", "mock-chat", 1, Duration.ofMillis(400), Duration.ZERO,
                true, 32, "hello", 0.7, null);
    }

    @Test
    void parsesDelayedContentAfterEmptyRoleFrameAndHandlesSpacesAndLiteralErrorWord() throws Exception {
        String sse = String.join("\n",
                "data: { \"choices\" : [ { \"delta\" : { \"role\" : \"assistant\" , \"content\" : \"\" } , \"finish_reason\" : null } ] }",
                "",
                "data: { \"choices\" : [ { \"delta\" : { \"content\" : \"this mentions \\\"error\\\" safely\" } , \"finish_reason\" : null } ] }",
                "",
                "data: { \"choices\" : [ { \"delta\" : { } , \"finish_reason\" : \"stop\" } ] }",
                "",
                "data: [DONE]",
                "");

        long[] ticks = {10_000_000L, 180_000_000L, 250_000_000L};
        AtomicInteger idx = new AtomicInteger();
        LoadGen.StreamOutcome out = LoadGen.parseStream(
                new BufferedReader(new StringReader(sse)), 0L,
                () -> ticks[Math.min(idx.getAndIncrement(), ticks.length - 1)]);

        assertThat(out.ok()).isTrue();
        assertThat(out.errorKind()).isNull();
        assertThat(out.firstFrameNanos()).isEqualTo(10_000_000L);
        assertThat(out.firstContentNanos()).isEqualTo(180_000_000L);
        assertThat(out.firstToolCallNanos()).isEqualTo(-1L);
        assertThat(out.chunks()).isEqualTo(3);
    }

    @Test
    void pureToolCallStreamCountsNoContentSeparatelyAndNeverSubstitutesTotalLatency() throws Exception {
        String sse = String.join("\n",
                "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"\"},\"finish_reason\":null}]}",
                "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"type\":\"function\",\"function\":{\"name\":\"lookup\",\"arguments\":\"{}\"}}]},\"finish_reason\":null}]}",
                "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"tool_calls\"}]}",
                "data: [DONE]",
                "");

        long[] ticks = {15_000_000L, 120_000_000L, 140_000_000L};
        AtomicInteger idx = new AtomicInteger();
        LoadGen.StreamOutcome out = LoadGen.parseStream(
                new BufferedReader(new StringReader(sse)), 0L,
                () -> ticks[Math.min(idx.getAndIncrement(), ticks.length - 1)]);

        assertThat(out.ok()).isTrue();
        assertThat(out.firstFrameNanos()).isEqualTo(15_000_000L);
        assertThat(out.firstContentNanos()).isEqualTo(-1L);
        assertThat(out.firstToolCallNanos()).isEqualTo(120_000_000L);

        LoadGen.Stats stats = new LoadGen.Stats();
        stats.okStream(out, 500_000_000L);

        assertThat(stats.ok.sum()).isEqualTo(1L);
        assertThat(stats.errors.sum()).isZero();
        assertThat(stats.firstFrameSamples()).isEqualTo(1L);
        assertThat(stats.ttftSamples()).as("pure tool call must not fabricate a content TTFT sample").isZero();
        assertThat(stats.noContent.sum()).isEqualTo(1L);
        assertThat(stats.firstToolCallSamples()).isEqualTo(1L);

        JsonNode json = LoadGen.MAPPER.readTree(stats.json(1.0, streamConfig("http://localhost")));
        assertThat(json.get("ttftSamples").asLong()).isZero();
        assertThat(json.get("noContentSamples").asLong()).isEqualTo(1L);
        assertThat(json.get("ttftMs").isNull()).isTrue();
        assertThat(json.get("firstToolCallSamples").asLong()).isEqualTo(1L);
        assertThat(json.at("/firstToolCallMs/p50").asDouble()).isEqualTo(120.0);
        assertThat(json.at("/totalMs/p50").asDouble()).isEqualTo(500.0);
    }

    @Test
    void rejectsInStreamErrorMissingTerminatorAndBareDone() throws Exception {
        String inStreamError = String.join("\n",
                "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"\"},\"finish_reason\":null}]}",
                "data: {\"choices\":[{\"delta\":{\"content\":\"partial\"},\"finish_reason\":null}]}",
                "data: {\"error\":{\"message\":\"upstream died\",\"type\":\"upstream_error\"}}",
                "");
        LoadGen.StreamOutcome errOut = LoadGen.parseStream(
                new BufferedReader(new StringReader(inStreamError)), 0L, new AtomicLong(50_000_000L)::get);
        assertThat(errOut.ok()).isFalse();
        assertThat(errOut.errorKind()).isEqualTo("stream_error");

        String missingDone = String.join("\n",
                "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"\"},\"finish_reason\":null}]}",
                "data: {\"choices\":[{\"delta\":{\"content\":\"partial\"},\"finish_reason\":\"stop\"}]}",
                "");
        LoadGen.StreamOutcome truncOut = LoadGen.parseStream(
                new BufferedReader(new StringReader(missingDone)), 0L, new AtomicLong(50_000_000L)::get);
        assertThat(truncOut.ok()).isFalse();
        assertThat(truncOut.errorKind()).isEqualTo("incomplete_stream");

        String bareDone = "data: [DONE]\n";
        LoadGen.StreamOutcome bareOut = LoadGen.parseStream(
                new BufferedReader(new StringReader(bareDone)), 0L, new AtomicLong(50_000_000L)::get);
        assertThat(bareOut.ok()).isFalse();
        assertThat(bareOut.errorKind()).isEqualTo("incomplete_stream");
    }

    @Test
    void endToEndHttpRunSeparatesFirstFrameFromDelayedContentAndCountsErrors() throws Exception {
        AtomicInteger seq = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/chat/completions", exchange -> {
            exchange.getRequestBody().readAllBytes();
            exchange.getResponseHeaders().add("Content-Type", "text/event-stream");
            exchange.sendResponseHeaders(200, 0);
            int n = seq.incrementAndGet();
            try (OutputStream os = exchange.getResponseBody()) {
                os.write("data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"\"},\"finish_reason\":null}]}\n\n"
                        .getBytes(StandardCharsets.UTF_8));
                os.flush();
                if (n == 2) {
                    // Second response is truncated (no finish_reason, no [DONE]) -> must count as error.
                    os.write("data: {\"choices\":[{\"delta\":{\"content\":\"cut\"},\"finish_reason\":null}]}\n\n"
                            .getBytes(StandardCharsets.UTF_8));
                    os.flush();
                    return;
                }
                if (n == 3) {
                    // Third response sends in-stream error -> must count as error.
                    os.write("data: {\"error\":{\"message\":\"boom\"}}\n\n".getBytes(StandardCharsets.UTF_8));
                    os.flush();
                    return;
                }
                Thread.sleep(130);
                os.write("data: { \"choices\" : [ { \"delta\" : { \"content\" : \"Hello\" } , \"finish_reason\" : null } ] }\n\n"
                        .getBytes(StandardCharsets.UTF_8));
                os.flush();
                os.write("data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n"
                        .getBytes(StandardCharsets.UTF_8));
                os.write("data: [DONE]\n\n".getBytes(StandardCharsets.UTF_8));
                os.flush();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        server.start();
        try {
            String url = "http://127.0.0.1:" + server.getAddress().getPort() + "/v1/chat/completions";
            LoadGen.Config cfg = new LoadGen.Config(url, "sk-test", "mock-chat", 1,
                    Duration.ofMillis(700), Duration.ZERO, true, 32, "hi", 0.7, null);
            LoadGen.Stats stats = new LoadGen(cfg).run();

            assertThat(stats.ok.sum()).isGreaterThanOrEqualTo(2L);
            assertThat(stats.errors.sum()).isEqualTo(2L);
            assertThat(stats.errorKindCounts())
                    .containsEntry("incomplete_stream", 1L)
                    .containsEntry("stream_error", 1L);
            assertThat(stats.ttftSamples()).isEqualTo(stats.ok.sum());
            assertThat(stats.firstFrameSamples()).isEqualTo(stats.ok.sum());
            assertThat(stats.noContent.sum()).isZero();
            assertThat(stats.ttftP50Ms() - stats.firstFrameP50Ms())
                    .as("delayed content TTFT must be cleanly separated from opening role frame")
                    .isGreaterThanOrEqualTo(90.0);
        } finally {
            server.stop(0);
        }
    }
}
