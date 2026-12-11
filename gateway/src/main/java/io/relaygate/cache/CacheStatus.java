package io.relaygate.cache;

public enum CacheStatus {
    /** Request is not cacheable (sampling temperature, bypass header, cache disabled). */
    SKIP,
    MISS,
    HIT,
    SEMANTIC_HIT;

    public boolean isHit() {
        return this == HIT || this == SEMANTIC_HIT;
    }
}
