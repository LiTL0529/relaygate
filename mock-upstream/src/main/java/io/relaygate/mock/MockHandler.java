package io.relaygate.mock;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.springframework.http.MediaType;
import org.springframework.http.ReactiveHttpOutputMessage;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.BodyInserter;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;

@Component
public class MockHandler {
    private static final String[] WORDS = {
            "Relay", "Gate", " streams", " tokens", " through", " a", " reactive", " pipeline", ",", " 网关",
            "负责", "限流", "、", "路由", "和", "容错", "。", " The", " quick", " answer", " is", " 42", ".", "\n"};

    private final ObjectMapper mapper = new ObjectMapper();
    private final AtomicReference<MockSettings> settings = new AtomicReference<>(MockSettings.defaults());
    private final LongAdder requests = new LongAdder();
    private final LongAdder failures = new LongAdder();
    private final LongAdder active = new LongAdder();

    // ---------------------------------------------------------------- OpenAI

    public Mono<ServerResponse> chatCompletions(ServerRequest request) {
        return request.bodyToMono(JsonNode.class).flatMap(body -> {
            requests.increment();
            MockSettings s = settings.get();
            if (shouldFail(s)) return fail(s);
            String model = body.path("model").asText("mock-gpt");
            int n = outputTokens(body, s);
            long prompt = estimatePrompt(body);
            if (!body.path("stream").asBoolean(false)) {
                return Mono.delay(Duration.ofMillis(ttft(s) + s.firstContentDelayMs() + streamMillis(s, n))).flatMap(x -> {
                    ObjectNode r = mapper.createObjectNode();
                    r.put("id", "chatcmpl-" + UUID.randomUUID());
                    r.put("object", "chat.completion");
                    r.put("created", Instant.now().getEpochSecond());
                    r.put("model", model);
                    ObjectNode c = r.putArray("choices").addObject();
                    c.put("index", 0);
                    c.putObject("message").put("role", "assistant").put("content", text(0, n));
                    c.put("finish_reason", "stop");
                    r.set("usage", usage(prompt, n));
                    return ServerResponse.ok().contentType(MediaType.APPLICATION_JSON).bodyValue(r);
                });
            }
            boolean includeUsage = body.path("stream_options").path("include_usage").asBoolean(false);
            String id = "chatcmpl-" + UUID.randomUUID();
            long created = Instant.now().getEpochSecond();

            Flux<String> contentFrames = tokenChunks(s, n).map(range -> openAiChunk(id, created, model,
                    mapper.createObjectNode().put("content", text(range[0], range[1])), null));
            if (s.firstContentDelayMs() > 0) {
                contentFrames = contentFrames.delaySubscription(Duration.ofMillis(s.firstContentDelayMs()));
            }
            Flux<String> frames = Flux.concat(
                    Mono.just(openAiChunk(id, created, model, mapper.createObjectNode().put("role", "assistant").put("content", ""), null)),
                    contentFrames,
                    Mono.just(openAiChunk(id, created, model, mapper.createObjectNode(), "stop")),
                    includeUsage ? Mono.fromSupplier(() -> {
                        ObjectNode u = header(id, created, model);
                        u.putArray("choices");
                        u.set("usage", usage(prompt, n));
                        return write(u);
                    }) : Mono.empty(),
                    Mono.just("[DONE]"));
            return sse(frames.delaySubscription(Duration.ofMillis(ttft(s))), null);
        });
    }

    // ---------------------------------------------------------------- Anthropic

    public Mono<ServerResponse> anthropicMessages(ServerRequest request) {
        return request.bodyToMono(JsonNode.class).flatMap(body -> {
            requests.increment();
            MockSettings s = settings.get();
            if (shouldFail(s)) return fail(s);
            String model = body.path("model").asText("mock-claude");
            int n = body.path("max_tokens").asInt(s.outputTokens()) > 0 ? Math.min(s.outputTokens(), body.path("max_tokens").asInt()) : s.outputTokens();
            long prompt = estimatePrompt(body);
            String id = "msg_" + UUID.randomUUID().toString().replace("-", "");

            ObjectNode start = mapper.createObjectNode().put("type", "message_start");
            ObjectNode msg = start.putObject("message");
            msg.put("id", id).put("type", "message").put("role", "assistant").put("model", model);
            msg.putArray("content");
            msg.putObject("usage").put("input_tokens", prompt).put("output_tokens", 1);
            ObjectNode blockStart = mapper.createObjectNode().put("type", "content_block_start").put("index", 0);
            blockStart.putObject("content_block").put("type", "text").put("text", "");

            List<String[]> head = List.of(
                    new String[]{"message_start", write(start)},
                    new String[]{"content_block_start", write(blockStart)},
                    new String[]{"ping", "{\"type\":\"ping\"}"});
            ObjectNode delta = mapper.createObjectNode().put("type", "message_delta");
            delta.putObject("delta").put("stop_reason", "end_turn").putNull("stop_sequence");
            delta.putObject("usage").put("output_tokens", n);
            List<String[]> tail = List.of(
                    new String[]{"content_block_stop", "{\"type\":\"content_block_stop\",\"index\":0}"},
                    new String[]{"message_delta", write(delta)},
                    new String[]{"message_stop", "{\"type\":\"message_stop\"}"});

            Flux<String[]> contentEvents = tokenChunks(s, n).map(r -> {
                ObjectNode d = mapper.createObjectNode().put("type", "content_block_delta").put("index", 0);
                d.putObject("delta").put("type", "text_delta").put("text", text(r[0], r[1]));
                return new String[]{"content_block_delta", write(d)};
            });
            if (s.firstContentDelayMs() > 0) {
                contentEvents = contentEvents.delaySubscription(Duration.ofMillis(s.firstContentDelayMs()));
            }
            Flux<String[]> events = Flux.concat(
                    Flux.fromIterable(head),
                    contentEvents,
                    Flux.fromIterable(tail));
            return sseNamed(events.delaySubscription(Duration.ofMillis(ttft(s))));
        });
    }

    // ---------------------------------------------------------------- embeddings

    /** Deterministic "embedding": hashed character bigrams. Similar strings get similar vectors. */
    public Mono<ServerResponse> embeddings(ServerRequest request) {
        return request.bodyToMono(JsonNode.class).flatMap(body -> {
            JsonNode input = body.path("input");
            List<String> texts = new ArrayList<>();
            if (input.isArray()) input.forEach(t -> texts.add(t.asText()));
            else texts.add(input.asText());
            ObjectNode r = mapper.createObjectNode();
            r.put("object", "list");
            ArrayNode data = r.putArray("data");
            for (int i = 0; i < texts.size(); i++) {
                ObjectNode e = data.addObject();
                e.put("object", "embedding");
                e.put("index", i);
                ArrayNode vec = e.putArray("embedding");
                for (float f : embed(texts.get(i))) vec.add(f);
            }
            r.put("model", body.path("model").asText("mock-embedding"));
            r.set("usage", usage(texts.stream().mapToLong(t -> t.length() / 4 + 1).sum(), 0));
            return ServerResponse.ok().contentType(MediaType.APPLICATION_JSON).bodyValue(r);
        });
    }

    static float[] embed(String text) {
        float[] v = new float[256];
        String t = text.toLowerCase().replaceAll("\\s+", " ").trim();
        for (int i = 0; i + 1 < t.length(); i++) {
            int h = (t.charAt(i) * 31 + t.charAt(i + 1)) & 0x7fffffff;
            v[h % 256] += 1;
        }
        return v;
    }

    // ---------------------------------------------------------------- admin

    public Mono<ServerResponse> getConfig(ServerRequest request) {
        return ServerResponse.ok().contentType(MediaType.APPLICATION_JSON).bodyValue(settings.get());
    }

    /** Partial update, e.g. {@code {"failureRate": 1.0}} to simulate an outage. */
    public Mono<ServerResponse> setConfig(ServerRequest request) {
        return request.bodyToMono(JsonNode.class).flatMap(patch -> {
            MockSettings cur = settings.get();
            MockSettings next = new MockSettings(
                    patch.path("ttftMs").asLong(cur.ttftMs()),
                    patch.path("jitterMs").asLong(cur.jitterMs()),
                    Math.max(0, patch.path("firstContentDelayMs").asLong(cur.firstContentDelayMs())),
                    patch.path("tokensPerSecond").asDouble(cur.tokensPerSecond()),
                    patch.path("outputTokens").asInt(cur.outputTokens()),
                    Math.max(1, patch.path("tokensPerChunk").asInt(cur.tokensPerChunk())),
                    patch.path("failureRate").asDouble(cur.failureRate()),
                    patch.path("failStatus").asInt(cur.failStatus()));
            settings.set(next);
            return ServerResponse.ok().contentType(MediaType.APPLICATION_JSON).bodyValue(next);
        });
    }

    public Mono<ServerResponse> stats(ServerRequest request) {
        ObjectNode n = mapper.createObjectNode();
        n.put("requests", requests.sum());
        n.put("injectedFailures", failures.sum());
        n.put("activeStreams", active.sum());
        return ServerResponse.ok().contentType(MediaType.APPLICATION_JSON).bodyValue(n);
    }

    // ---------------------------------------------------------------- helpers

    /** Emits [from, to) token ranges at the configured pace. */
    private Flux<int[]> tokenChunks(MockSettings s, int n) {
        int per = Math.max(1, s.tokensPerChunk());
        int chunks = (n + per - 1) / per;
        Flux<Integer> idx = s.tokensPerSecond() <= 0
                ? Flux.range(0, chunks)
                : Flux.interval(Duration.ZERO, Duration.ofNanos((long) (1e9 * per / s.tokensPerSecond())))
                // the HTTP writer requests one frame at a time; interval cannot slow down, so buffer the ticks
                .onBackpressureBuffer()
                .take(chunks)
                .map(Long::intValue);
        return idx.map(i -> new int[]{i * per, Math.min(n, (i + 1) * per)});
    }

    private Mono<ServerResponse> sse(Flux<String> data, String unused) {
        Flux<byte[]> frames = data.map(d -> ("data: " + d + "\n\n").getBytes(StandardCharsets.UTF_8));
        return streamBytes(frames);
    }

    private Mono<ServerResponse> sseNamed(Flux<String[]> events) {
        return streamBytes(events.map(e -> ("event: " + e[0] + "\ndata: " + e[1] + "\n\n").getBytes(StandardCharsets.UTF_8)));
    }

    private Mono<ServerResponse> streamBytes(Flux<byte[]> frames) {
        Flux<byte[]> tracked = frames
                .doOnSubscribe(x -> active.increment())
                .doFinally(x -> active.decrement());
        BodyInserter<Flux<byte[]>, ReactiveHttpOutputMessage> inserter =
                (msg, ctx) -> msg.writeAndFlushWith(tracked.map(b -> Mono.just(msg.bufferFactory().wrap(b))));
        return ServerResponse.ok().contentType(MediaType.TEXT_EVENT_STREAM).body(inserter);
    }

    private boolean shouldFail(MockSettings s) {
        boolean fail = s.failureRate() > 0 && ThreadLocalRandom.current().nextDouble() < s.failureRate();
        if (fail) failures.increment();
        return fail;
    }

    private Mono<ServerResponse> fail(MockSettings s) {
        ObjectNode err = mapper.createObjectNode();
        err.putObject("error").put("message", "injected failure").put("type", "server_error");
        return ServerResponse.status(s.failStatus()).contentType(MediaType.APPLICATION_JSON).bodyValue(err);
    }

    private static long ttft(MockSettings s) {
        return s.ttftMs() + (s.jitterMs() > 0 ? ThreadLocalRandom.current().nextLong(s.jitterMs() + 1) : 0);
    }

    private static long streamMillis(MockSettings s, int n) {
        return s.tokensPerSecond() <= 0 ? 0 : (long) (1000.0 * n / s.tokensPerSecond());
    }

    private static int outputTokens(JsonNode body, MockSettings s) {
        int max = body.has("max_completion_tokens") ? body.path("max_completion_tokens").asInt() : body.path("max_tokens").asInt(0);
        return max > 0 ? Math.min(max, s.outputTokens()) : s.outputTokens();
    }

    private static long estimatePrompt(JsonNode body) {
        return body.path("messages").toString().length() / 4 + 1;
    }

    private static String text(int from, int to) {
        StringBuilder sb = new StringBuilder();
        for (int i = from; i < to; i++) sb.append(WORDS[i % WORDS.length]);
        return sb.toString();
    }

    private ObjectNode usage(long prompt, long completion) {
        return mapper.createObjectNode().put("prompt_tokens", prompt).put("completion_tokens", completion).put("total_tokens", prompt + completion);
    }

    private ObjectNode header(String id, long created, String model) {
        ObjectNode n = mapper.createObjectNode();
        n.put("id", id);
        n.put("object", "chat.completion.chunk");
        n.put("created", created);
        n.put("model", model);
        return n;
    }

    private String openAiChunk(String id, long created, String model, ObjectNode delta, String finish) {
        ObjectNode n = header(id, created, model);
        ObjectNode c = n.putArray("choices").addObject();
        c.put("index", 0);
        c.set("delta", delta);
        if (finish == null) c.putNull("finish_reason");
        else c.put("finish_reason", finish);
        return write(n);
    }

    private String write(JsonNode n) {
        try {
            return mapper.writeValueAsString(n);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
