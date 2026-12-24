package io.relaygate.provider;

import io.relaygate.common.UpstreamException;
import io.relaygate.config.RelayGateProperties.ProviderProps;
import io.relaygate.protocol.ChatChunk;
import io.relaygate.protocol.ChatRequest;
import org.springframework.http.MediaType;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Flux;

public class AnthropicAdapter implements ProviderAdapter {
    static final String API_VERSION = "2023-06-01";

    private final WebClient webClient;
    private final int defaultMaxTokens;

    public AnthropicAdapter(WebClient webClient, int defaultMaxTokens) {
        this.webClient = webClient;
        this.defaultMaxTokens = defaultMaxTokens;
    }

    @Override
    public Flux<ChatChunk> stream(ProviderProps provider, String upstreamModel, ChatRequest request) {
        return Flux.defer(() -> {
            AnthropicTranslator.StreamTranslator translator = new AnthropicTranslator.StreamTranslator();
            return webClient.post()
                    .uri(provider.baseUrl() + "/v1/messages")
                    .headers(h -> {
                        if (provider.apiKey() != null && !provider.apiKey().isBlank()) h.set("x-api-key", provider.apiKey());
                        h.set("anthropic-version", API_VERSION);
                        provider.headers().forEach(h::set);
                    })
                    .contentType(MediaType.APPLICATION_JSON)
                    .accept(MediaType.TEXT_EVENT_STREAM)
                    .bodyValue(AnthropicTranslator.toAnthropicRequest(request, upstreamModel, defaultMaxTokens))
                    .exchangeToFlux(resp -> {
                        if (resp.statusCode().isError()) {
                            return resp.bodyToMono(String.class).defaultIfEmpty("")
                                    .flatMapMany(body -> Flux.error(new UpstreamException(resp.statusCode().value(), body)));
                        }
                        return resp.bodyToFlux(OpenAiCompatibleAdapter.SSE);
                    })
                    .filter(sse -> sse.data() != null && !sse.data().isBlank())
                    .concatMapIterable(sse -> translator.onEvent(sse.event(), sse.data()))
                    .onErrorMap(IllegalArgumentException.class, e -> new UpstreamException(502, "invalid upstream JSON"))
                    .concatWith(Flux.defer(() -> translator.complete()
                            ? Flux.empty() : Flux.error(new UpstreamException(502, "incomplete Anthropic stream"))));
        });
    }
}
