package io.relaygate.protocol;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class ChunkAggregatorTest {

    @Test
    void mergesContentToolCallArgumentsAndUsage() {
        List<String> stream = List.of(
                "{\"id\":\"c1\",\"created\":1,\"model\":\"gpt\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"\"},\"finish_reason\":null}]}",
                "{\"id\":\"c1\",\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_a\",\"type\":\"function\",\"function\":{\"name\":\"search\",\"arguments\":\"\"}}]}}]}",
                "{\"id\":\"c1\",\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"{\\\"q\\\":\"}}]}}]}",
                "{\"id\":\"c1\",\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":1,\"id\":\"call_b\",\"type\":\"function\",\"function\":{\"name\":\"fetch\",\"arguments\":\"{}\"}}]}}]}",
                "{\"id\":\"c1\",\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"\\\"java\\\"}\"}}]}}]}",
                "{\"id\":\"c1\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"tool_calls\"}]}",
                "{\"id\":\"c1\",\"choices\":[],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":20,\"total_tokens\":30}}");
        ChunkAggregator agg = new ChunkAggregator();
        stream.forEach(s -> agg.accept(ChatChunk.parse(s)));

        ObjectNode c = agg.toCompletion();
        JsonNode msg = c.get("choices").get(0).get("message");
        assertThat(c.get("object").asText()).isEqualTo("chat.completion");
        assertThat(msg.get("content").asText()).isEmpty();
        assertThat(msg.get("tool_calls")).hasSize(2);
        assertThat(msg.get("tool_calls").get(0).get("function").get("arguments").asText()).isEqualTo("{\"q\":\"java\"}");
        assertThat(msg.get("tool_calls").get(1).get("function").get("name").asText()).isEqualTo("fetch");
        assertThat(c.get("usage").get("total_tokens").asLong()).isEqualTo(30);
    }

    @Test
    void replayRoundTrip() {
        ChunkAggregator agg = new ChunkAggregator();
        agg.accept(ChatChunk.parse("{\"id\":\"x\",\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"你好，这是一段会被切成多个分片重放的缓存内容，用来验证重放不会丢字。\"}}]}"));
        agg.accept(ChatChunk.parse("{\"id\":\"x\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":4}}"));
        ObjectNode original = agg.toCompletion();

        ChunkAggregator again = new ChunkAggregator();
        List<ChatChunk> replay = CompletionReplayer.toChunks(original);
        replay.forEach(again::accept);
        assertThat(replay.size()).isGreaterThan(3);
        assertThat(again.toCompletion().get("choices")).isEqualTo(original.get("choices"));
        assertThat(again.usage()).isEqualTo(new Usage(3, 4));
    }
}
