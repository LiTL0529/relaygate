package io.relaygate.provider;

import io.relaygate.config.ProviderType;
import io.relaygate.config.RelayGateProperties;
import io.relaygate.config.RelayGateProperties.ProviderProps;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;

import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.Map;

@Component
public class ProviderRegistry {
    private final Map<String, ProviderProps> providers = new LinkedHashMap<>();
    private final Map<ProviderType, ProviderAdapter> adapters = new EnumMap<>(ProviderType.class);

    public ProviderRegistry(RelayGateProperties props, WebClient upstreamWebClient) {
        for (ProviderProps p : props.providers()) {
            if (p.id() == null || p.baseUrl() == null) {
                throw new IllegalStateException("provider needs 'id' and 'base-url': " + p);
            }
            String baseUrl = p.baseUrl().endsWith("/") ? p.baseUrl().substring(0, p.baseUrl().length() - 1) : p.baseUrl();
            providers.put(p.id(), new ProviderProps(p.id(), p.type(), baseUrl, p.apiKey(), p.headers()));
        }
        adapters.put(ProviderType.OPENAI, new OpenAiCompatibleAdapter(upstreamWebClient));
        adapters.put(ProviderType.ANTHROPIC, new AnthropicAdapter(upstreamWebClient, props.rateLimit().defaultMaxTokens()));
    }

    public ProviderProps provider(String id) {
        ProviderProps p = providers.get(id);
        if (p == null) throw new IllegalStateException("unknown provider: " + id);
        return p;
    }

    public boolean exists(String id) {
        return providers.containsKey(id);
    }

    public ProviderAdapter adapterFor(ProviderProps provider) {
        return adapters.get(provider.type());
    }
}
