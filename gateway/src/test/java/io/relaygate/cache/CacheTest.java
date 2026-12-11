package io.relaygate.cache;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.relaygate.MutableClock;
import io.relaygate.common.Json;
import io.relaygate.protocol.ChatRequest;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

class CacheTest {

    private static ChatRequest req(String json) {
        return ChatRequest.from((ObjectNode) Json.read(json));
    }

    @Test
    void exactKeyIgnoresFieldOrderAndTransportButIsolatesTenants() {
        ChatRequest a = req("{\"model\":\"m\",\"temperature\":0,\"stream\":true,\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}");
        ChatRequest b = req("{\"messages\":[{\"content\":\"hi\",\"role\":\"user\"}],\"temperature\":0,\"model\":\"m\"}");
        assertThat(CacheKeys.exactKey("t1", a)).isEqualTo(CacheKeys.exactKey("t1", b));
        assertThat(CacheKeys.exactKey("t1", a)).isNotEqualTo(CacheKeys.exactKey("t2", a));

        ChatRequest other = req("{\"model\":\"m\",\"temperature\":0.5,\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}");
        assertThat(CacheKeys.exactKey("t1", a)).isNotEqualTo(CacheKeys.exactKey("t1", other));
    }

    @Test
    void semanticPartitionIgnoresOnlyTheLastUserMessage() {
        ChatRequest a = req("{\"model\":\"m\",\"messages\":[{\"role\":\"system\",\"content\":\"s\"},{\"role\":\"user\",\"content\":\"q1\"}]}");
        ChatRequest b = req("{\"model\":\"m\",\"messages\":[{\"role\":\"system\",\"content\":\"s\"},{\"role\":\"user\",\"content\":\"q2\"}]}");
        ChatRequest c = req("{\"model\":\"m\",\"messages\":[{\"role\":\"system\",\"content\":\"other\"},{\"role\":\"user\",\"content\":\"q1\"}]}");
        assertThat(CacheKeys.semanticPartition("t", a)).isEqualTo(CacheKeys.semanticPartition("t", b));
        assertThat(CacheKeys.semanticPartition("t", a)).isNotEqualTo(CacheKeys.semanticPartition("t", c));
    }

    @Test
    void semanticCacheMatchesAboveThresholdAndExpires() {
        MutableClock clock = new MutableClock(0);
        SemanticCache cache = new SemanticCache(10, Duration.ofSeconds(60), clock);
        ObjectNode answer = Json.object().put("answer", 42);
        cache.put("p", new float[]{1, 0, 0}, answer);

        assertThat(cache.find("p", new float[]{0.95f, 0.1f, 0}, 0.9)).contains(answer);
        assertThat(cache.find("p", new float[]{0, 1, 0}, 0.9)).isEmpty();
        assertThat(cache.find("other", new float[]{1, 0, 0}, 0.9)).isEmpty();

        clock.advance(61_000);
        assertThat(cache.find("p", new float[]{1, 0, 0}, 0.9)).isEmpty();
    }

    @Test
    void onlyDeterministicRequestsAreCachedByDefault() {
        assertThat(ResponseCache.cacheable(req("{\"model\":\"m\",\"temperature\":0,\"messages\":[{\"role\":\"user\",\"content\":\"x\"}]}"), CacheMode.DEFAULT)).isTrue();
        assertThat(ResponseCache.cacheable(req("{\"model\":\"m\",\"temperature\":0.7,\"messages\":[{\"role\":\"user\",\"content\":\"x\"}]}"), CacheMode.DEFAULT)).isFalse();
        assertThat(ResponseCache.cacheable(req("{\"model\":\"m\",\"messages\":[{\"role\":\"user\",\"content\":\"x\"}]}"), CacheMode.DEFAULT)).isFalse();
        assertThat(ResponseCache.cacheable(req("{\"model\":\"m\",\"temperature\":0.7,\"messages\":[{\"role\":\"user\",\"content\":\"x\"}]}"), CacheMode.FORCE)).isTrue();
        assertThat(ResponseCache.cacheable(req("{\"model\":\"m\",\"temperature\":0,\"messages\":[{\"role\":\"user\",\"content\":\"x\"}]}"), CacheMode.BYPASS)).isFalse();
    }
}
