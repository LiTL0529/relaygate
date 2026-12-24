package io.relaygate.cache;

public enum CacheStatus {
    /** Request is not cacheable (sampling temperature, bypass header, cache disabled). */
    SKIP,
    MISS,
    HIT,
    SEMANTIC_HIT,
    /** Non-stream request waited for and shared an identical in-flight upstream call. */
    COALESCED;

    public boolean isHit() {
        return this == HIT || this == SEMANTIC_HIT;
    }
}
