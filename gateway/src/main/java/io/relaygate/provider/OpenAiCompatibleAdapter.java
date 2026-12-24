package io.relaygate.provider;

import io.relaygate.common.UpstreamException;
import io.relaygate.config.RelayGateProperties.ProviderProps;
import io.relaygate.protocol.ChatChunk;
import io.relaygate.protocol.ChatRequest;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Flux;

public class OpenAiCompatibleAdapter implements ProviderAdapter {
    static final ParameterizedTypeReference<ServerSentEvent<String>> SSE = new ParameterizedTypeReference<>() {
    };

    private final WebClient webClient;

    public OpenAiCompatibleAdapter(WebClient webClient) {
        this.webClient = webClient;
    }

    @Override
    public Flux<ChatChunk> stream(ProviderProps provider, String upstreamModel, ChatRequest request) {
        return webClient.post()
                .uri(provider.baseUrl() + "/chat/completions")
                .headers(h -> {
                    if (provider.apiKey() != null && !provider.apiKey().isBlank()) h.setBearerAuth(provider.apiKey());
                    provider.headers().forEach(h::set);
                })
                .contentType(MediaType.APPLICATION_JSON)
                .accept(MediaType.TEXT_EVENT_STREAM)
                .bodyValue(request.toOpenAiUpstream(upstreamModel))
                .exchangeToFlux(resp -> {
                    if (resp.statusCode().isError()) {
                        return resp.bodyToMono(String.class).defaultIfEmpty("")
                                .flatMapMany(body -> Flux.error(new UpstreamException(resp.statusCode().value(), body)));
                    }
                    return resp.bodyToFlux(SSE);
                })
                .transformDeferred(OpenAiCompatibleAdapter::decode);
    }

    // 每个订阅独享标记。收到 [DONE] 后仍读完 HTTP 响应体，让连接正常回池。
    private static Flux<ChatChunk> decode(Flux<ServerSentEvent<String>> events) {
        class Progress { boolean finished, done; }
        Progress state = new Progress();
        return events.<ChatChunk>handle((event, sink) -> {
            String data = event.data();
            if (data == null || data.isBlank()) return;
            if (state.done) throw new UpstreamException(502, "unexpected data after [DONE]");
            if ("[DONE]".equals(data.trim())) {
                state.done = true;
                return;
            }
            ChatChunk chunk = ChatChunk.parse(data);
            if (chunk.json().has("error")) throw new UpstreamException(502, data);
            if (chunk.json().at("/choices/0/finish_reason").isTextual()
                    && !chunk.json().at("/choices/0/finish_reason").asText().isBlank()) state.finished = true;
            sink.next(chunk);
        }).onErrorMap(IllegalArgumentException.class, e -> new UpstreamException(502, "invalid upstream JSON"))
          .concatWith(Flux.defer(() -> state.done && state.finished
                  ? Flux.empty() : Flux.error(new UpstreamException(502, "incomplete OpenAI stream"))));
    }
}
