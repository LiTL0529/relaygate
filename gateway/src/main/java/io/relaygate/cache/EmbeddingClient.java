package io.relaygate.cache;

import com.fasterxml.jackson.databind.JsonNode;
import io.relaygate.common.Json;
import io.relaygate.config.RelayGateProperties.ProviderProps;
import org.springframework.http.MediaType;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

import java.time.Duration;

/** Calls an OpenAI-compatible {@code /embeddings} endpoint. */
public class EmbeddingClient {
    private final WebClient webClient;
    private final ProviderProps provider;
    private final String model;
    private final Duration timeout;

    public EmbeddingClient(WebClient webClient, ProviderProps provider, String model, Duration timeout) {
        this.webClient = webClient;
        this.provider = provider;
        this.model = model;
        this.timeout = timeout;
    }

    public Mono<float[]> embed(String text) {
        return webClient.post()
                .uri(provider.baseUrl() + "/embeddings")
                .headers(h -> {
                    if (provider.apiKey() != null && !provider.apiKey().isBlank()) h.setBearerAuth(provider.apiKey());
                })
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(Json.object().put("model", model).put("input", text))
                .retrieve()
                .bodyToMono(JsonNode.class)
                .timeout(timeout)
                .map(body -> {
                    JsonNode arr = body.path("data").path(0).path("embedding");
                    float[] v = new float[arr.size()];
                    for (int i = 0; i < v.length; i++) v[i] = (float) arr.get(i).asDouble();
                    return v;
                });
    }
}
