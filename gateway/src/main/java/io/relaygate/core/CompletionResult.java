package io.relaygate.core;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.relaygate.cache.CacheStatus;

/** Aggregated non-stream response paired with its cache/coalescing outcome. */
public record CompletionResult(CacheStatus cacheStatus, ObjectNode completion) {
}
