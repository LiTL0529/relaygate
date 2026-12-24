package io.relaygate;

import com.fasterxml.jackson.databind.JsonNode;
import io.relaygate.common.Json;
import org.reactivestreams.Publisher;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;
import reactor.netty.http.server.HttpServerRequest;
import reactor.netty.http.server.HttpServerResponse;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/** A scriptable upstream for tests: OpenAI chat, Anthropic messages and embeddings on one port. */
public final class FakeUpstream implements AutoCloseable {
    public enum Mode {OK, TOOL_CALL, ERROR_500, ERROR_400, HANG}

    public volatile Mode mode = Mode.OK;
    public volatile Duration chunkDelay = Duration.ZERO;
    public volatile Duration firstContentDelay = Duration.ZERO;
    public volatile int repeat = 1;
    public final AtomicInteger hits = new AtomicInteger();
    /** TCP connections accepted, to verify the gateway's upstream pool reuses connections. */
    public final AtomicInteger connections = new AtomicInteger();
    public volatile String lastBody;
    private final DisposableServer server;

    public static final String CONTENT = "Hello from fake upstream";

    public FakeUpstream() {
        server = HttpServer.create().host("127.0.0.1").port(0)
                .doOnChannelInit((observer, channel, address) -> connections.incrementAndGet())
                .route(r -> r.post("/v1/chat/completions", this::openai)
                        .post("/v1/messages", this::anthropic)
                        .post("/v1/embeddings", this::embeddings))
                .bindNow();
    }

    public String url() {
        return "http://127.0.0.1:" + server.port();
    }

    public void reset() {
        mode = Mode.OK;
        chunkDelay = Duration.ZERO;
        firstContentDelay = Duration.ZERO;
        repeat = 1;
        hits.set(0);
        lastBody = null;
    }

    private Publisher<Void> openai(HttpServerRequest req, HttpServerResponse res) {
        return req.receive().aggregate().asString().flatMap(body -> {
            hits.incrementAndGet();
            lastBody = body;
            switch (mode) {
                case ERROR_500:
                    return res.status(500).sendString(Mono.just("{\"error\":{\"message\":\"boom\"}}")).then();
                case ERROR_400:
                    return res.status(400).sendString(Mono.just("{\"error\":{\"message\":\"bad param\"}}")).then();
                case HANG:
                    return Mono.never();
                default:
                    break;
            }
            JsonNode b = Json.read(body);
            String model = b.path("model").asText();
            List<String> frames = new ArrayList<>();
            frames.add(chunk(model, "{\"role\":\"assistant\",\"content\":\"\"}", null));
            if (mode == Mode.TOOL_CALL) {
                frames.add(chunk(model, "{\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"type\":\"function\",\"function\":{\"name\":\"lookup\",\"arguments\":\"\"}}]}", null));
                frames.add(chunk(model, "{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"{\\\"id\\\":7}\"}}]}", null));
                frames.add(chunk(model, "{}", "tool_calls"));
            } else {
                for (int i = 0; i < repeat; i++) {
                    for (String w : CONTENT.split("(?<= )")) frames.add(chunk(model, "{\"content\":\"" + w + "\"}", null));
                }
                frames.add(chunk(model, "{}", "stop"));
            }
            if (b.path("stream_options").path("include_usage").asBoolean()) {
                frames.add("{\"id\":\"fake\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"" + model
                        + "\",\"choices\":[],\"usage\":{\"prompt_tokens\":11,\"completion_tokens\":7,\"total_tokens\":18}}");
            }
            frames.add("[DONE]");
            Flux<String> out = Flux.fromIterable(frames).map(f -> "data: " + f + "\n\n");
            if (!chunkDelay.isZero()) out = out.delayElements(chunkDelay);
            if (!firstContentDelay.isZero()) {
                out = out.index().concatMap(frame -> frame.getT1() == 1L
                        ? Mono.delay(firstContentDelay).thenReturn(frame.getT2())
                        : Mono.just(frame.getT2()));
            }
            return res.header("Content-Type", "text/event-stream").sendString(out).then();
        });
    }

    private Publisher<Void> anthropic(HttpServerRequest req, HttpServerResponse res) {
        return req.receive().aggregate().asString().flatMap(body -> {
            hits.incrementAndGet();
            lastBody = body;
            if (mode == Mode.ERROR_500) {
                return res.status(529).sendString(Mono.just("{\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\"}}")).then();
            }
            List<String> events = new ArrayList<>();
            events.add(ev("message_start", "{\"type\":\"message_start\",\"message\":{\"id\":\"msg_fake\",\"model\":\"claude-fake\",\"usage\":{\"input_tokens\":13,\"output_tokens\":1}}}"));
            events.add(ev("content_block_start", "{\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}"));
            for (String w : CONTENT.split("(?<= )")) {
                events.add(ev("content_block_delta", "{\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"" + w + "\"}}"));
            }
            events.add(ev("content_block_stop", "{\"type\":\"content_block_stop\",\"index\":0}"));
            events.add(ev("message_delta", "{\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":5}}"));
            events.add(ev("message_stop", "{\"type\":\"message_stop\"}"));
            return res.header("Content-Type", "text/event-stream").sendString(Flux.fromIterable(events)).then();
        });
    }

    private Publisher<Void> embeddings(HttpServerRequest req, HttpServerResponse res) {
        return req.receive().aggregate().asString().flatMap(body -> {
            String text = Json.read(body).path("input").asText().toLowerCase().replaceAll("[^a-z ]", "");
            float[] v = new float[64];
            for (int i = 0; i + 1 < text.length(); i++) v[((text.charAt(i) * 31 + text.charAt(i + 1)) & 0x7fffffff) % 64] += 1;
            StringBuilder sb = new StringBuilder("{\"data\":[{\"embedding\":[");
            for (int i = 0; i < v.length; i++) sb.append(i == 0 ? "" : ",").append(v[i]);
            sb.append("]}]}");
            return res.header("Content-Type", "application/json").sendString(Mono.just(sb.toString())).then();
        });
    }

    private static String chunk(String model, String delta, String finish) {
        return "{\"id\":\"fake\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"" + model
                + "\",\"choices\":[{\"index\":0,\"delta\":" + delta + ",\"finish_reason\":"
                + (finish == null ? "null" : "\"" + finish + "\"") + "}]}";
    }

    private static String ev(String name, String data) {
        return "event: " + name + "\ndata: " + data + "\n\n";
    }

    @Override
    public void close() {
        server.disposeNow();
    }
}
