package io.relaygate.protocol;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.relaygate.common.Json;

import java.util.ArrayList;
import java.util.List;

/** Turns a cached {@code chat.completion} back into a chunk stream, so cache hits work for streaming clients. */
public final class CompletionReplayer {
    private static final int PIECE = 24;

    private CompletionReplayer() {
    }

    public static List<ChatChunk> toChunks(ObjectNode completion) {
        List<ChatChunk> out = new ArrayList<>();
        String id = completion.path("id").asText("chatcmpl-cache");
        long created = completion.path("created").asLong();
        String model = completion.path("model").asText();
        JsonNode choice = completion.path("choices").path(0);
        JsonNode message = choice.path("message");

        ObjectNode first = Json.object();
        first.put("role", "assistant");
        first.put("content", "");
        out.add(chunk(id, created, model, first, null));

        String content = message.path("content").isTextual() ? message.get("content").asText() : "";
        for (int i = 0; i < content.length(); ) {
            int end = Math.min(content.length(), i + PIECE);
            if (end < content.length() && Character.isHighSurrogate(content.charAt(end - 1))) end++;
            ObjectNode d = Json.object();
            d.put("content", content.substring(i, end));
            out.add(chunk(id, created, model, d, null));
            i = end;
        }
        JsonNode toolCalls = message.path("tool_calls");
        if (toolCalls.isArray() && !toolCalls.isEmpty()) {
            ObjectNode d = Json.object();
            ArrayNode arr = d.putArray("tool_calls");
            int idx = 0;
            for (JsonNode tc : toolCalls) {
                ObjectNode t = ((ObjectNode) tc).deepCopy();
                t.put("index", idx++);
                arr.add(t);
            }
            out.add(chunk(id, created, model, d, null));
        }
        out.add(chunk(id, created, model, Json.object(), choice.path("finish_reason").asText("stop")));

        if (completion.hasNonNull("usage")) {
            ObjectNode u = Json.object();
            u.put("id", id);
            u.put("object", "chat.completion.chunk");
            u.put("created", created);
            u.put("model", model);
            u.putArray("choices");
            u.set("usage", completion.get("usage").deepCopy());
            out.add(ChatChunk.of(u));
        }
        return out;
    }

    static ChatChunk chunk(String id, long created, String model, ObjectNode delta, String finishReason) {
        ObjectNode n = Json.object();
        n.put("id", id);
        n.put("object", "chat.completion.chunk");
        n.put("created", created);
        n.put("model", model);
        ObjectNode c = n.putArray("choices").addObject();
        c.put("index", 0);
        c.set("delta", delta);
        if (finishReason == null) c.putNull("finish_reason");
        else c.put("finish_reason", finishReason);
        return ChatChunk.of(n);
    }
}
