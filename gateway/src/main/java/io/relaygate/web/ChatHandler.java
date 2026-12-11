package io.relaygate.web;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.relaygate.auth.Tenant;
import io.relaygate.cache.CacheMode;
import io.relaygate.common.Errors;
import io.relaygate.common.GatewayException;
import io.relaygate.common.Json;
import io.relaygate.core.ChatResult;
import io.relaygate.core.ChatService;
import io.relaygate.protocol.ChatRequest;
import io.relaygate.protocol.ChunkAggregator;
import io.relaygate.routing.ModelRouter;
import org.springframework.http.MediaType;
import org.springframework.http.ReactiveHttpOutputMessage;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.BodyInserter;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

@Component
public class ChatHandler {
    static final String CACHE_HEADER = "X-RelayGate-Cache";
    private static final byte[] DONE = "data: [DONE]\n\n".getBytes(StandardCharsets.US_ASCII);

    private final ChatService chatService;
    private final ModelRouter router;

    public ChatHandler(ChatService chatService, ModelRouter router) {
        this.chatService = chatService;
        this.router = router;
    }

    public Mono<ServerResponse> completions(ServerRequest request) {
        Tenant tenant = (Tenant) request.attribute(ApiKeyAuthFilter.TENANT_ATTR).orElseThrow(GatewayException::unauthorized);
        String rid = request.headers().firstHeader("X-Request-Id");
        String requestId = rid != null && !rid.isBlank() && rid.length() <= 64 ? rid : UUID.randomUUID().toString();
        CacheMode mode = CacheMode.fromHeader(request.headers().firstHeader(CACHE_HEADER));

        return request.bodyToMono(ObjectNode.class)
                .switchIfEmpty(Mono.error(() -> GatewayException.badRequest("request body is required")))
                .map(ChatRequest::from)
                .flatMap(req -> chatService.chat(tenant, req, mode, requestId)
                        .flatMap(result -> req.stream() ? stream(req, result, requestId) : aggregate(result, requestId)));
    }

    /**
     * Writes raw SSE frames ({@code data: <json>\n\n}) and flushes each one. The response is committed only when
     * the first frame is written, so an error before the first token still becomes a proper HTTP error status
     * (429 / 502 / 503) instead of a 200 with an error event.
     */
    private Mono<ServerResponse> stream(ChatRequest req, ChatResult result, String requestId) {
        boolean includeUsage = req.includeUsage();
        AtomicBoolean started = new AtomicBoolean();
        Flux<byte[]> frames = result.chunks()
                .filter(c -> includeUsage || !c.usageOnly())
                .map(c -> {
                    started.set(true);
                    return frame(c.data());
                })
                .concatWith(Mono.just(DONE))
                .onErrorResume(e -> started.get()
                        ? Mono.just(frame(Json.write(Errors.body(GatewayException.upstreamFailed(e)))))
                        : Mono.error(e));

        BodyInserter<Flux<byte[]>, ReactiveHttpOutputMessage> inserter =
                (msg, ctx) -> msg.writeAndFlushWith(frames.map(b -> Mono.just(msg.bufferFactory().wrap(b))));
        return ServerResponse.ok()
                .contentType(MediaType.TEXT_EVENT_STREAM)
                .header("Cache-Control", "no-cache")
                .header("X-Accel-Buffering", "no")
                .header(CACHE_HEADER, result.cacheStatus().name())
                .header("X-Request-Id", requestId)
                .body(inserter);
    }

    private Mono<ServerResponse> aggregate(ChatResult result, String requestId) {
        ChunkAggregator agg = new ChunkAggregator();
        return result.chunks()
                .doOnNext(agg::accept)
                .then(Mono.fromSupplier(agg::toCompletion))
                .flatMap(body -> ServerResponse.ok()
                        .contentType(MediaType.APPLICATION_JSON)
                        .header(CACHE_HEADER, result.cacheStatus().name())
                        .header("X-Request-Id", requestId)
                        .bodyValue(body));
    }

    public Mono<ServerResponse> models(ServerRequest request) {
        ObjectNode root = Json.object();
        root.put("object", "list");
        ArrayNode data = root.putArray("data");
        for (String alias : router.aliases()) {
            data.addObject().put("id", alias).put("object", "model").put("created", 0).put("owned_by", "relaygate");
        }
        return ServerResponse.ok().contentType(MediaType.APPLICATION_JSON).bodyValue(root);
    }

    static byte[] frame(String json) {
        return ("data: " + json + "\n\n").getBytes(StandardCharsets.UTF_8);
    }
}
