package io.relaygate.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

import java.time.Duration;
import java.util.List;
import java.util.Map;

@ConfigurationProperties(prefix = "relaygate")
public record RelayGateProperties(
        @DefaultValue List<TenantProps> tenants,
        @DefaultValue List<ProviderProps> providers,
        @DefaultValue List<ModelProps> models,
        @DefaultValue RateLimitProps rateLimit,
        @DefaultValue CacheProps cache,
        @DefaultValue UsageProps usage,
        @DefaultValue UpstreamProps upstream,
        @DefaultValue BreakerProps breaker,
        String adminKey) {

    /** A tenant (team / application) owning one or more API keys and sharing one quota. */
    public record TenantProps(String id,
                              @DefaultValue List<String> keys,
                              @DefaultValue("0") long tpm,
                              @DefaultValue("0") long rpm) {
    }

    public record ProviderProps(String id,
                                @DefaultValue("openai") ProviderType type,
                                String baseUrl,
                                String apiKey,
                                @DefaultValue Map<String, String> headers) {
    }

    /** A public model alias that clients use, backed by one or more upstream deployments. */
    public record ModelProps(String name,
                             @DefaultValue("weighted") RoutingStrategy strategy,
                             @DefaultValue List<DeploymentProps> deployments) {
    }

    public record DeploymentProps(String provider, String model, @DefaultValue("1") int weight) {
    }

    public record RateLimitProps(@DefaultValue("local") String backend,
                                 @DefaultValue("1024") int defaultMaxTokens,
                                 @DefaultValue("true") boolean failOpen) {
    }

    public record CacheProps(@DefaultValue ExactCacheProps exact,
                             @DefaultValue SemanticCacheProps semantic) {
    }

    public record ExactCacheProps(@DefaultValue("true") boolean enabled,
                                  @DefaultValue("10m") Duration ttl,
                                  @DefaultValue("10000") long maxEntries,
                                  @DefaultValue("1024") int maxInFlightKeys,
                                  @DefaultValue("120s") Duration coalesceTimeout) {
    }

    public record SemanticCacheProps(@DefaultValue("false") boolean enabled,
                                     @DefaultValue("0.92") double threshold,
                                     String embeddingProvider,
                                     String embeddingModel,
                                     @DefaultValue("10m") Duration ttl,
                                     @DefaultValue("1000") int maxEntriesPerPartition,
                                     @DefaultValue("1500ms") Duration embeddingTimeout) {
    }

    public record UsageProps(@DefaultValue("500") int batchSize,
                             @DefaultValue("1s") Duration flushInterval,
                             @DefaultValue("100000") int bufferSize) {
    }

    public record UpstreamProps(@DefaultValue("5s") Duration connectTimeout,
                                @DefaultValue("30s") Duration firstTokenTimeout,
                                @DefaultValue("60s") Duration idleTimeout,
                                @DefaultValue("5000") int maxConnections,
                                @DefaultValue("3") int maxAttempts) {
    }

    public record BreakerProps(@DefaultValue("20") int windowSize,
                               @DefaultValue("5") int minCalls,
                               @DefaultValue("0.5") double failureRateThreshold,
                               @DefaultValue("15s") Duration openDuration) {
    }
}
