package io.relaygate.cache;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.relaygate.config.RelayGateProperties;
import io.relaygate.protocol.ChatRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;

import java.util.Optional;

/**
 * Two-level response cache: exact match first (hash of the canonical request), then semantic match
 * (embedding similarity of the last user message within a partition).
 * <p>
 * Only "deterministic" requests are cached by default (temperature == 0): caching a sampled answer silently
 * changes the product's behaviour, so for temperature &gt; 0 the client must opt in with
 * {@code X-RelayGate-Cache: force}.
 */
public class ResponseCache {
    private static final Logger log = LoggerFactory.getLogger(ResponseCache.class);

    private final Cache<String, ObjectNode> exact;
    private final SemanticCache semantic;
    private final EmbeddingClient embeddings;
    private final double threshold;

    public ResponseCache(RelayGateProperties.CacheProps props, SemanticCache semantic, EmbeddingClient embeddings) {
        this.exact = props.exact().enabled()
                ? Caffeine.newBuilder().maximumSize(props.exact().maxEntries()).expireAfterWrite(props.exact().ttl()).build()
                : null;
        this.semantic = semantic;
        this.embeddings = embeddings;
        this.threshold = props.semantic().threshold();
    }

    public Mono<CacheLookup> lookup(String tenant, ChatRequest req, CacheMode mode) {
        if (!cacheable(req, mode) || (exact == null && semantic == null)) return Mono.just(CacheLookup.SKIP);

        String key = null;
        if (exact != null) {
            key = CacheKeys.exactKey(tenant, req);
            ObjectNode hit = exact.getIfPresent(key);
            if (hit != null) return Mono.just(CacheLookup.hit(CacheStatus.HIT, hit.deepCopy()));
        }
        return lookupSemantic(tenant, req, key);
    }

    /** True when exact caching is enabled and the request is eligible for exact caching / coalescing. */
    public boolean canExactCache(ChatRequest req, CacheMode mode) {
        return exact != null && cacheable(req, mode);
    }

    /** Direct exact-cache lookup returning a defensive copy to avoid shared mutation across callers. */
    public ObjectNode getExactIfPresent(String exactKey) {
        if (exact == null || exactKey == null) return null;
        ObjectNode hit = exact.getIfPresent(exactKey);
        return hit == null ? null : hit.deepCopy();
    }

    /** Semantic-only lookup used after an exact cache miss (or by a coalescing leader). */
    public Mono<CacheLookup> lookupSemantic(String tenant, ChatRequest req, String exactKey) {
        String query = lastUserText(req);
        if (semantic == null || embeddings == null || query == null) {
            return Mono.just(CacheLookup.miss(exactKey, null, null));
        }
        String partition = CacheKeys.semanticPartition(tenant, req);
        return embeddings.embed(query)
                .map(vec -> semantic.find(partition, vec, threshold)
                        .map(c -> CacheLookup.hit(CacheStatus.SEMANTIC_HIT, c.deepCopy()))
                        .orElseGet(() -> CacheLookup.miss(exactKey, partition, vec)))
                .onErrorResume(e -> {
                    // the cache must never fail a request: degrade to exact-only
                    log.debug("embedding failed, skipping semantic cache: {}", e.toString());
                    return Mono.just(CacheLookup.miss(exactKey, null, null));
                })
                .defaultIfEmpty(CacheLookup.miss(exactKey, null, null));
    }

    public void store(CacheLookup lookup, ObjectNode completion) {
        if (!lookup.storable()) return;
        String finish = completion.path("choices").path(0).path("finish_reason").asText("");
        if (!"stop".equals(finish) && !"tool_calls".equals(finish)) return; // never cache truncated output
        ObjectNode copy = completion.deepCopy();
        if (exact != null && lookup.exactKey() != null) exact.put(lookup.exactKey(), copy);
        if (semantic != null && lookup.partition() != null && lookup.embedding() != null) {
            semantic.put(lookup.partition(), lookup.embedding(), copy);
        }
    }

    static boolean cacheable(ChatRequest req, CacheMode mode) {
        return switch (mode) {
            case BYPASS -> false;
            case FORCE -> true;
            case DEFAULT -> req.temperature().isPresent() && req.temperature().getAsDouble() == 0.0;
        };
    }

    static String lastUserText(ChatRequest req) {
        JsonNode last = req.messages().get(req.messages().size() - 1);
        if (!"user".equals(last.path("role").asText())) return null;
        String text = ChatRequest.text(last.get("content"));
        return text.isBlank() ? null : text;
    }

    public Optional<Long> exactSize() {
        return exact == null ? Optional.empty() : Optional.of(exact.estimatedSize());
    }
}
