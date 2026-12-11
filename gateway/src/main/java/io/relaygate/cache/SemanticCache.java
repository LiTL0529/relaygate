package io.relaygate.cache;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;

import java.time.Clock;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Optional;

/**
 * In-memory semantic cache: partition -> bounded list of (normalized embedding, response), brute-force cosine.
 * <p>
 * Partitions are small (same tenant + same system prompt + same params), so a linear scan of a few hundred
 * vectors is microseconds - cheaper than running an ANN index. A vector database (Milvus / pgvector / Redis
 * Search) becomes worthwhile only when partitions hold tens of thousands of entries.
 */
public class SemanticCache {
    private record Entry(float[] vector, ObjectNode completion, long expiresAt) {
    }

    private final Cache<String, ArrayDeque<Entry>> partitions;
    private final int maxPerPartition;
    private final long ttlMillis;
    private final Clock clock;

    public SemanticCache(int maxPerPartition, Duration ttl, Clock clock) {
        this.maxPerPartition = maxPerPartition;
        this.ttlMillis = ttl.toMillis();
        this.clock = clock;
        this.partitions = Caffeine.newBuilder().maximumSize(10_000).expireAfterAccess(ttl).build();
    }

    public Optional<ObjectNode> find(String partition, float[] query, double threshold) {
        ArrayDeque<Entry> entries = partitions.getIfPresent(partition);
        if (entries == null) return Optional.empty();
        long now = clock.millis();
        float[] q = normalize(query);
        Entry best = null;
        double bestScore = -1;
        synchronized (entries) {
            entries.removeIf(e -> e.expiresAt() < now);
            for (Entry e : entries) {
                double s = dot(q, e.vector());
                if (s > bestScore) {
                    bestScore = s;
                    best = e;
                }
            }
        }
        return best != null && bestScore >= threshold ? Optional.of(best.completion()) : Optional.empty();
    }

    public void put(String partition, float[] vector, ObjectNode completion) {
        ArrayDeque<Entry> entries = partitions.get(partition, k -> new ArrayDeque<>());
        Entry e = new Entry(normalize(vector), completion, clock.millis() + ttlMillis);
        synchronized (entries) {
            if (entries.size() >= maxPerPartition) entries.pollFirst();
            entries.addLast(e);
        }
    }

    static float[] normalize(float[] v) {
        double norm = 0;
        for (float x : v) norm += x * x;
        norm = Math.sqrt(norm);
        if (norm == 0) return v.clone();
        float[] out = new float[v.length];
        for (int i = 0; i < v.length; i++) out[i] = (float) (v[i] / norm);
        return out;
    }

    static double dot(float[] a, float[] b) {
        if (a.length != b.length) return -1;
        double s = 0;
        for (int i = 0; i < a.length; i++) s += a[i] * b[i];
        return s;
    }
}
