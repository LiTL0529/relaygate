package io.relaygate.protocol;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.relaygate.common.Json;

import java.time.Instant;
import java.util.Map;
import java.util.TreeMap;

/**
 * Folds a stream of chunks into one {@code chat.completion} object.
 * <p>
 * The gateway always streams from upstream; non-stream client requests are served by this aggregator. One code
 * path means failover, TTFT tracking, usage settlement and caching behave identically for both modes.
 */
public final class ChunkAggregator {
    private String id;
    private String model;
    private long created;
    private String systemFingerprint;
    private final StringBuilder content = new StringBuilder();
    private boolean sawContent;
    private String finishReason;
    private Usage usage;
    private final Map<Integer, ToolCall> toolCalls = new TreeMap<>();

    private static final class ToolCall {
        String id;
        String name;
        final StringBuilder arguments = new StringBuilder();
    }

    public void accept(ChatChunk chunk) {
        JsonNode j = chunk.json();
        if (id == null && j.hasNonNull("id")) id = j.get("id").asText();
        if (model == null && j.hasNonNull("model")) model = j.get("model").asText();
        if (created == 0 && j.has("created")) created = j.get("created").asLong();
        if (systemFingerprint == null && j.hasNonNull("system_fingerprint")) {
            systemFingerprint = j.get("system_fingerprint").asText();
        }
        Usage u = chunk.usage();
        if (u != null) usage = u;

        JsonNode choice = j.path("choices").path(0);
        if (choice.isMissingNode()) return;
        JsonNode delta = choice.path("delta");
        if (delta.path("content").isTextual()) {
            content.append(delta.get("content").asText());
            sawContent = true;
        }
        JsonNode tcs = delta.path("tool_calls");
        if (tcs.isArray()) {
            for (JsonNode tc : tcs) {
                ToolCall call = toolCalls.computeIfAbsent(tc.path("index").asInt(0), k -> new ToolCall());
                if (tc.hasNonNull("id")) call.id = tc.get("id").asText();
                JsonNode fn = tc.path("function");
                if (fn.hasNonNull("name")) call.name = fn.get("name").asText();
                if (fn.path("arguments").isTextual()) call.arguments.append(fn.get("arguments").asText());
            }
        }
        if (choice.hasNonNull("finish_reason")) finishReason = choice.get("finish_reason").asText();
    }

    public Usage usage() {
        return usage;
    }

    public String content() {
        return content.toString();
    }

    public ObjectNode toCompletion() {
        ObjectNode root = Json.object();
        root.put("id", id == null ? "chatcmpl-relaygate" : id);
        root.put("object", "chat.completion");
        root.put("created", created == 0 ? Instant.now().getEpochSecond() : created);
        root.put("model", model == null ? "unknown" : model);
        if (systemFingerprint != null) root.put("system_fingerprint", systemFingerprint);

        ObjectNode choice = root.putArray("choices").addObject();
        choice.put("index", 0);
        ObjectNode message = choice.putObject("message");
        message.put("role", "assistant");
        if (sawContent || toolCalls.isEmpty()) message.put("content", content.toString());
        else message.putNull("content");
        if (!toolCalls.isEmpty()) {
            ArrayNode arr = message.putArray("tool_calls");
            for (ToolCall tc : toolCalls.values()) {
                ObjectNode t = arr.addObject();
                t.put("id", tc.id);
                t.put("type", "function");
                ObjectNode fn = t.putObject("function");
                fn.put("name", tc.name);
                fn.put("arguments", tc.arguments.toString());
            }
        }
        if (finishReason == null) choice.putNull("finish_reason");
        else choice.put("finish_reason", finishReason);
        if (usage != null) root.set("usage", usage.toJson());
        return root;
    }
}
