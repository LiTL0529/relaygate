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
                // filter, not takeWhile: cancelling on [DONE] would abort the HTTP body before its final chunk is
                // read, and reactor-netty then closes the connection instead of returning it to the pool. Under
                // load that turns every request into a new TCP handshake and piles up TIME_WAIT sockets.
                .filter(sse -> sse.data() != null && !sse.data().isBlank() && !"[DONE]".equals(sse.data().trim()))
                .map(sse -> {
                    ChatChunk chunk = ChatChunk.parse(sse.data());
                    if (chunk.json().has("error")) {
                        throw new UpstreamException(502, sse.data());
                    }
                    return chunk;
                });
    }
}
