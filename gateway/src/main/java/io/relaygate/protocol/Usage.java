package io.relaygate.protocol;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.relaygate.common.Json;

public record Usage(long promptTokens, long completionTokens) {

    public long total() {
        return promptTokens + completionTokens;
    }

    /** Returns null when the node carries no usage. */
    public static Usage from(JsonNode node) {
        if (node == null || !node.isObject()) return null;
        if (!node.has("prompt_tokens") && !node.has("completion_tokens")) return null;
        return new Usage(node.path("prompt_tokens").asLong(0), node.path("completion_tokens").asLong(0));
    }

    public ObjectNode toJson() {
        ObjectNode n = Json.object();
        n.put("prompt_tokens", promptTokens);
        n.put("completion_tokens", completionTokens);
        n.put("total_tokens", total());
        return n;
    }
}
