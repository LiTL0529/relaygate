package io.relaygate.cache;

import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * Result of a cache lookup. On a miss it carries what is needed to store the response later
 * (exact key, semantic partition and the already computed query embedding - so it is computed only once).
 */
public record CacheLookup(CacheStatus status, ObjectNode completion, String exactKey, String partition, float[] embedding) {

    public static final CacheLookup SKIP = new CacheLookup(CacheStatus.SKIP, null, null, null, null);

    public static CacheLookup hit(CacheStatus status, ObjectNode completion) {
        return new CacheLookup(status, completion, null, null, null);
    }

    public static CacheLookup miss(String exactKey, String partition, float[] embedding) {
        return new CacheLookup(CacheStatus.MISS, null, exactKey, partition, embedding);
    }

    public boolean storable() {
        return status == CacheStatus.MISS && (exactKey != null || (partition != null && embedding != null));
    }
}
