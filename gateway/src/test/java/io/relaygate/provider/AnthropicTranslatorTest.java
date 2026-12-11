package io.relaygate.provider;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.relaygate.common.Json;
import io.relaygate.common.UpstreamException;
import io.relaygate.protocol.ChatChunk;
import io.relaygate.protocol.ChatRequest;
import io.relaygate.protocol.ChunkAggregator;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AnthropicTranslatorTest {

    @Test
    void translatesRequestIncludingToolsAndToolResults() {
        ChatRequest req = ChatRequest.from((ObjectNode) Json.read("""
                {"model":"claude","max_tokens":256,"temperature":0.2,"stop":"END",
                 "messages":[
                   {"role":"system","content":"You are terse."},
                   {"role":"user","content":"Weather in Paris?"},
                   {"role":"assistant","content":null,"tool_calls":[
                      {"id":"call_1","type":"function","function":{"name":"get_weather","arguments":"{\\"city\\":\\"Paris\\"}"}}]},
                   {"role":"tool","tool_call_id":"call_1","content":"18C sunny"},
                   {"role":"user","content":"Thanks"}],
                 "tools":[{"type":"function","function":{"name":"get_weather","description":"weather",
                           "parameters":{"type":"object","properties":{"city":{"type":"string"}}}}}],
                 "tool_choice":"required"}"""));

        ObjectNode out = AnthropicTranslator.toAnthropicRequest(req, "claude-sonnet", 1024);

        assertThat(out.get("model").asText()).isEqualTo("claude-sonnet");
        assertThat(out.get("max_tokens").asInt()).isEqualTo(256);
        assertThat(out.get("system").asText()).isEqualTo("You are terse.");
        assertThat(out.get("stop_sequences").get(0).asText()).isEqualTo("END");
        assertThat(out.get("tool_choice").get("type").asText()).isEqualTo("any");
        assertThat(out.get("tools").get(0).get("input_schema").get("type").asText()).isEqualTo("object");

        JsonNode msgs = out.get("messages");
        assertThat(msgs).hasSize(3); // user, assistant(tool_use), user(tool_result + "Thanks" merged)
        assertThat(msgs.get(1).get("content").get(0).get("type").asText()).isEqualTo("tool_use");
        assertThat(msgs.get(1).get("content").get(0).get("input").get("city").asText()).isEqualTo("Paris");
        JsonNode last = msgs.get(2).get("content");
        assertThat(last.get(0).get("type").asText()).isEqualTo("tool_result");
        assertThat(last.get(0).get("tool_use_id").asText()).isEqualTo("call_1");
        assertThat(last.get(1).get("text").asText()).isEqualTo("Thanks");
    }

    @Test
    void translatesStreamOfTextAndToolUse() {
        AnthropicTranslator.StreamTranslator t = new AnthropicTranslator.StreamTranslator();
        List<ChatChunk> chunks = new ArrayList<>();
        String[][] events = {
                {"message_start", "{\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"model\":\"claude-x\",\"usage\":{\"input_tokens\":25,\"output_tokens\":1}}}"},
                {"content_block_start", "{\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}"},
                {"content_block_delta", "{\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"Let me \"}}"},
                {"content_block_delta", "{\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"check.\"}}"},
                {"content_block_stop", "{\"type\":\"content_block_stop\",\"index\":0}"},
                {"content_block_start", "{\"type\":\"content_block_start\",\"index\":1,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_1\",\"name\":\"get_weather\",\"input\":{}}}"},
                {"content_block_delta", "{\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"city\\\": \"}}"},
                {"content_block_delta", "{\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"\\\"Paris\\\"}\"}}"},
                {"ping", "{\"type\":\"ping\"}"},
                {"message_delta", "{\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"},\"usage\":{\"output_tokens\":42}}"},
                {"message_stop", "{\"type\":\"message_stop\"}"}};
        for (String[] e : events) chunks.addAll(t.onEvent(e[0], e[1]));

        ChunkAggregator agg = new ChunkAggregator();
        chunks.forEach(agg::accept);
        ObjectNode completion = agg.toCompletion();

        assertThat(completion.get("id").asText()).isEqualTo("msg_1");
        JsonNode msg = completion.get("choices").get(0).get("message");
        assertThat(msg.get("content").asText()).isEqualTo("Let me check.");
        JsonNode tc = msg.get("tool_calls").get(0);
        assertThat(tc.get("id").asText()).isEqualTo("toolu_1");
        assertThat(tc.get("function").get("name").asText()).isEqualTo("get_weather");
        assertThat(Json.read(tc.get("function").get("arguments").asText()).get("city").asText()).isEqualTo("Paris");
        assertThat(completion.get("choices").get(0).get("finish_reason").asText()).isEqualTo("tool_calls");
        assertThat(completion.get("usage").get("prompt_tokens").asLong()).isEqualTo(25);
        assertThat(completion.get("usage").get("completion_tokens").asLong()).isEqualTo(42);
        assertThat(chunks.get(chunks.size() - 1).usageOnly()).isTrue();
    }

    @Test
    void errorEventBecomesUpstreamException() {
        AnthropicTranslator.StreamTranslator t = new AnthropicTranslator.StreamTranslator();
        assertThatThrownBy(() -> t.onEvent("error", "{\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\",\"message\":\"Overloaded\"}}"))
                .isInstanceOf(UpstreamException.class)
                .satisfies(e -> assertThat(((UpstreamException) e).status()).isEqualTo(529));
    }
}
