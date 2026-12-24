package io.relaygate.config;

import io.netty.channel.ChannelOption;
import io.relaygate.cache.EmbeddingClient;
import io.relaygate.cache.ResponseCache;
import io.relaygate.cache.SemanticCache;
import io.relaygate.metrics.GatewayMetrics;
import io.relaygate.provider.ProviderRegistry;
import io.relaygate.ratelimit.LocalRateLimiter;
import io.relaygate.ratelimit.RateLimiter;
import io.relaygate.ratelimit.RedisRateLimiter;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.netty.http.client.HttpClient;
import reactor.netty.resources.ConnectionProvider;

import java.time.Clock;
import java.time.Duration;

@Configuration
public class GatewayConfig {

    @Bean
    public Clock clock() {
        return Clock.systemUTC();
    }

    /**
     * One shared, pooled client for every upstream.
     * <p>
     * {@code responseTimeout} in reactor-netty is a <em>read-idle</em> timeout (a ReadTimeoutHandler that is reset on
     * every read), not a total deadline - exactly the "no chunk for N seconds" rule a streaming proxy needs, and it
     * runs on the connection's own event loop. The shorter time-to-first-token deadline is applied per request
     * in the pipeline.
     */
    @Bean
    public WebClient upstreamWebClient(RelayGateProperties props) {
        RelayGateProperties.UpstreamProps u = props.upstream();
        ConnectionProvider pool = ConnectionProvider.builder("upstream")
                .maxConnections(u.maxConnections())
                .pendingAcquireMaxCount(u.maxConnections() * 2)
                .pendingAcquireTimeout(Duration.ofSeconds(10))
                .maxIdleTime(Duration.ofSeconds(50))
                .evictInBackground(Duration.ofSeconds(30))
                .build();
        HttpClient http = HttpClient.create(pool)
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, (int) u.connectTimeout().toMillis())
                .responseTimeout(u.idleTimeout())
                .keepAlive(true);
        return WebClient.builder()
                .clientConnector(new ReactorClientHttpConnector(http))
                .codecs(c -> c.defaultCodecs().maxInMemorySize(16 * 1024 * 1024))
                .build();
    }

    @Bean
    public RateLimiter rateLimiter(RelayGateProperties props, Clock clock, ObjectProvider<ReactiveStringRedisTemplate> redis,
                                   GatewayMetrics metrics) {
        if ("redis".equalsIgnoreCase(props.rateLimit().backend())) {
            return new RedisRateLimiter(redis.getObject(), clock, props.rateLimit().failOpen(), metrics);
        }
        return new LocalRateLimiter(clock);
    }

    @Bean
    public ResponseCache responseCache(RelayGateProperties props, ProviderRegistry providers, WebClient upstreamWebClient, Clock clock) {
        RelayGateProperties.SemanticCacheProps s = props.cache().semantic();
        SemanticCache semantic = null;
        EmbeddingClient embeddings = null;
        if (s.enabled()) {
            if (s.embeddingProvider() == null || s.embeddingModel() == null) {
                throw new IllegalStateException("semantic cache needs relaygate.cache.semantic.embedding-provider and embedding-model");
            }
            embeddings = new EmbeddingClient(upstreamWebClient, providers.provider(s.embeddingProvider()), s.embeddingModel(), s.embeddingTimeout());
            semantic = new SemanticCache(s.maxEntriesPerPartition(), s.ttl(), clock);
        }
        return new ResponseCache(props.cache(), semantic, embeddings);
    }
}
