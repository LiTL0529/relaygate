package io.relaygate.core;

import io.relaygate.cache.CacheStatus;
import io.relaygate.protocol.ChatChunk;
import reactor.core.publisher.Flux;

/** What the HTTP layer needs: the cache outcome (for response headers) and a lazy chunk stream. */
public record ChatResult(CacheStatus cacheStatus, Flux<ChatChunk> chunks) {
}
