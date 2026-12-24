package io.relaygate.protocol;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.relaygate.common.Json;

/**
 * One {@code chat.completion.chunk} in OpenAI format. {@code data} is the exact JSON text that is written to the
 * client: for OpenAI-compatible upstreams it is the upstream's bytes, passed through without re-serialisation.
 */
public record ChatChunk(String data, JsonNode json) {

    public static ChatChunk parse(String data) {
        return new ChatChunk(data, Json.read(data));
    }

    public static ChatChunk of(ObjectNode node) {
        return new ChatChunk(Json.write(node), node);
    }

    public String deltaText() {
        JsonNode content = json.path("choices").path(0).path("delta").path("content");
        return content.isTextual() ? content.asText() : null;
    }

    /** True when delta.content contains at least one character (excludes empty role-only opening frames). */
    public boolean hasContentDelta() {
        String text = deltaText();
        return text != null && !text.isEmpty();
    }

    public JsonNode toolCallsDelta() {
        JsonNode tc = json.path("choices").path(0).path("delta").path("tool_calls");
        return tc.isArray() ? tc : null;
    }

    /** True when delta.tool_calls contains at least one tool-call delta entry. */
    public boolean hasToolCallDelta() {
        JsonNode tc = toolCallsDelta();
        return tc != null && !tc.isEmpty();
    }

    public Usage usage() {
        return Usage.from(json.get("usage"));
    }

    /** The trailing chunk OpenAI sends for include_usage: empty choices plus usage. */
    public boolean usageOnly() {
        JsonNode choices = json.path("choices");
        return choices.isArray() && choices.isEmpty() && json.hasNonNull("usage");
    }
}
