package io.relaygate.protocol;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.relaygate.common.GatewayException;

import java.util.OptionalDouble;
import java.util.OptionalInt;

/**
 * An OpenAI Chat Completions request kept as a JSON tree, so that fields the gateway does not know about
 * (response_format, logprobs, vendor extensions ...) are forwarded untouched.
 */
public final class ChatRequest {
    private final ObjectNode body;

    private ChatRequest(ObjectNode body) {
        this.body = body;
    }

    public static ChatRequest from(ObjectNode body) {
        JsonNode model = body.path("model");
        if (!model.isTextual() || model.asText().isBlank()) {
            throw GatewayException.badRequest("'model' is required");
        }
        JsonNode messages = body.path("messages");
        if (!messages.isArray() || messages.isEmpty()) {
            throw GatewayException.badRequest("'messages' must be a non-empty array");
        }
        for (JsonNode m : messages) {
            if (!m.path("role").isTextual()) {
                throw GatewayException.badRequest("every message needs a 'role'");
            }
        }
        if (body.path("n").asInt(1) > 1) {
            throw GatewayException.badRequest("'n' > 1 is not supported by this gateway");
        }
        return new ChatRequest(body);
    }

    public String model() {
        return body.path("model").asText();
    }

    public boolean stream() {
        return body.path("stream").asBoolean(false);
    }

    /** Whether the client asked for the final usage-only chunk ({@code stream_options.include_usage}). */
    public boolean includeUsage() {
        return body.path("stream_options").path("include_usage").asBoolean(false);
    }

    public OptionalInt maxTokens() {
        JsonNode n = body.has("max_completion_tokens") ? body.get("max_completion_tokens") : body.get("max_tokens");
        return n != null && n.canConvertToInt() && n.asInt() > 0 ? OptionalInt.of(n.asInt()) : OptionalInt.empty();
    }

    public OptionalDouble temperature() {
        JsonNode n = body.get("temperature");
        return n != null && n.isNumber() ? OptionalDouble.of(n.asDouble()) : OptionalDouble.empty();
    }

    public ArrayNode messages() {
        return (ArrayNode) body.get("messages");
    }

    public ObjectNode body() {
        return body;
    }

    /**
     * Body for an OpenAI-compatible upstream. The gateway always streams from upstream (non-stream client
     * requests are aggregated by the gateway) and always asks for usage, which is what billing settles on.
     */
    public ObjectNode toOpenAiUpstream(String upstreamModel) {
        ObjectNode n = body.deepCopy();
        n.put("model", upstreamModel);
        n.put("stream", true);
        n.putObject("stream_options").put("include_usage", true);
        return n;
    }

    /** Plain text of a message's content (string, or the text parts of a multi-part array). */
    public static String text(JsonNode content) {
        if (content == null || content.isNull() || content.isMissingNode()) return "";
        if (content.isTextual()) return content.asText();
        if (content.isArray()) {
            StringBuilder sb = new StringBuilder();
            for (JsonNode part : content) {
                if ("text".equals(part.path("type").asText()) && part.path("text").isTextual()) {
                    if (!sb.isEmpty()) sb.append('\n');
                    sb.append(part.path("text").asText());
                }
            }
            return sb.toString();
        }
        return content.toString();
    }
}
