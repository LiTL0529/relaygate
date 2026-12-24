package io.relaygate.provider;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.relaygate.common.GatewayException;
import io.relaygate.common.Json;
import io.relaygate.common.UpstreamException;
import io.relaygate.protocol.ChatChunk;
import io.relaygate.protocol.ChatRequest;
import io.relaygate.protocol.Usage;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** OpenAI Chat Completions &lt;-&gt; Anthropic Messages translation, for requests and for streamed events. */
public final class AnthropicTranslator {
    private AnthropicTranslator() {
    }

    public static ObjectNode toAnthropicRequest(ChatRequest req, String model, int defaultMaxTokens) {
        ObjectNode src = req.body();
        ObjectNode out = Json.object();
        out.put("model", model);
        out.put("max_tokens", req.maxTokens().orElse(defaultMaxTokens));
        out.put("stream", true);
        if (src.has("temperature")) out.set("temperature", src.get("temperature"));
        if (src.has("top_p")) out.set("top_p", src.get("top_p"));
        JsonNode stop = src.get("stop");
        if (stop != null && !stop.isNull()) {
            ArrayNode seq = out.putArray("stop_sequences");
            if (stop.isArray()) stop.forEach(seq::add);
            else seq.add(stop.asText());
        }

        StringBuilder system = new StringBuilder();
        ArrayNode messages = out.putArray("messages");
        for (JsonNode m : req.messages()) {
            String role = m.path("role").asText();
            switch (role) {
                case "system", "developer" -> {
                    if (!system.isEmpty()) system.append("\n\n");
                    system.append(ChatRequest.text(m.get("content")));
                }
                case "user" -> append(messages, "user", contentBlocks(m.get("content")));
                case "assistant" -> {
                    ArrayNode blocks = Json.array();
                    String text = ChatRequest.text(m.get("content"));
                    if (!text.isEmpty()) blocks.addObject().put("type", "text").put("text", text);
                    for (JsonNode tc : m.path("tool_calls")) {
                        ObjectNode b = blocks.addObject();
                        b.put("type", "tool_use");
                        b.put("id", tc.path("id").asText());
                        b.put("name", tc.path("function").path("name").asText());
                        b.set("input", parseArguments(tc.path("function").path("arguments").asText("")));
                    }
                    append(messages, "assistant", blocks);
                }
                case "tool" -> {
                    ArrayNode blocks = Json.array();
                    ObjectNode b = blocks.addObject();
                    b.put("type", "tool_result");
                    b.put("tool_use_id", m.path("tool_call_id").asText());
                    b.put("content", ChatRequest.text(m.get("content")));
                    append(messages, "user", blocks);
                }
                default -> throw GatewayException.badRequest("unsupported message role: " + role);
            }
        }
        if (!system.isEmpty()) out.put("system", system.toString());

        JsonNode tools = src.get("tools");
        if (tools != null && tools.isArray() && !tools.isEmpty()) {
            ArrayNode t = out.putArray("tools");
            for (JsonNode tool : tools) {
                JsonNode fn = tool.path("function");
                ObjectNode x = t.addObject();
                x.put("name", fn.path("name").asText());
                if (fn.hasNonNull("description")) x.put("description", fn.get("description").asText());
                x.set("input_schema", fn.has("parameters") ? fn.get("parameters") : Json.object().put("type", "object"));
            }
            JsonNode choice = src.get("tool_choice");
            if (choice != null) {
                ObjectNode c = Json.object();
                if (choice.isTextual()) {
                    switch (choice.asText()) {
                        case "required" -> c.put("type", "any");
                        case "none" -> c.put("type", "none");
                        default -> c.put("type", "auto");
                    }
                } else {
                    c.put("type", "tool");
                    c.put("name", choice.path("function").path("name").asText());
                }
                out.set("tool_choice", c);
            }
        }
        return out;
    }

    /** Anthropic requires strictly alternating roles: consecutive same-role messages are merged. */
    private static void append(ArrayNode messages, String role, ArrayNode blocks) {
        if (blocks.isEmpty()) return;
        if (!messages.isEmpty()) {
            ObjectNode last = (ObjectNode) messages.get(messages.size() - 1);
            if (role.equals(last.path("role").asText())) {
                ((ArrayNode) last.get("content")).addAll(blocks);
                return;
            }
        }
        ObjectNode m = messages.addObject();
        m.put("role", role);
        m.set("content", blocks);
    }

    private static ArrayNode contentBlocks(JsonNode content) {
        ArrayNode blocks = Json.array();
        if (content == null || content.isNull()) return blocks;
        if (content.isTextual()) {
            blocks.addObject().put("type", "text").put("text", content.asText());
            return blocks;
        }
        for (JsonNode part : content) {
            String type = part.path("type").asText();
            if ("text".equals(type)) {
                blocks.addObject().put("type", "text").put("text", part.path("text").asText());
            } else if ("image_url".equals(type)) {
                String url = part.path("image_url").path("url").asText();
                ObjectNode img = blocks.addObject();
                img.put("type", "image");
                ObjectNode source = img.putObject("source");
                if (url.startsWith("data:")) {
                    int semi = url.indexOf(';');
                    int comma = url.indexOf(',');
                    source.put("type", "base64");
                    source.put("media_type", url.substring(5, semi > 0 ? semi : comma));
                    source.put("data", url.substring(comma + 1));
                } else {
                    source.put("type", "url");
                    source.put("url", url);
                }
            }
        }
        return blocks;
    }

    private static JsonNode parseArguments(String args) {
        if (args == null || args.isBlank()) return Json.object();
        try {
            return Json.read(args);
        } catch (IllegalArgumentException e) {
            return Json.object();
        }
    }

    /** Stateful translator for one Anthropic event stream. Not thread-safe; one instance per request. */
    public static final class StreamTranslator {
        private String id = "msg_unknown";
        private String model = "unknown";
        private final long created = Instant.now().getEpochSecond();
        private long inputTokens;
        private long outputTokens;
        private final Map<Integer, Integer> blockToToolIndex = new HashMap<>();
        private int nextToolIndex;
        private boolean finished;
        private boolean stopped;

        boolean complete() {
            return finished && stopped;
        }

        public List<ChatChunk> onEvent(String eventName, String data) {
            if (stopped) throw new UpstreamException(502, "unexpected event after message_stop");
            JsonNode j = Json.read(data);
            String type = j.path("type").asText(eventName == null ? "" : eventName);
            List<ChatChunk> out = new ArrayList<>(1);
            switch (type) {
                case "message_start" -> {
                    JsonNode msg = j.path("message");
                    id = msg.path("id").asText(id);
                    model = msg.path("model").asText(model);
                    JsonNode u = msg.path("usage");
                    inputTokens = u.path("input_tokens").asLong(0)
                            + u.path("cache_read_input_tokens").asLong(0)
                            + u.path("cache_creation_input_tokens").asLong(0);
                    outputTokens = u.path("output_tokens").asLong(0);
                    ObjectNode delta = Json.object();
                    delta.put("role", "assistant");
                    delta.put("content", "");
                    out.add(chunk(delta, null));
                }
                case "content_block_start" -> {
                    JsonNode block = j.path("content_block");
                    if ("tool_use".equals(block.path("type").asText())) {
                        int toolIndex = nextToolIndex++;
                        blockToToolIndex.put(j.path("index").asInt(), toolIndex);
                        ObjectNode delta = Json.object();
                        ObjectNode tc = delta.putArray("tool_calls").addObject();
                        tc.put("index", toolIndex);
                        tc.put("id", block.path("id").asText());
                        tc.put("type", "function");
                        tc.putObject("function").put("name", block.path("name").asText()).put("arguments", "");
                        out.add(chunk(delta, null));
                    } else if ("text".equals(block.path("type").asText()) && !block.path("text").asText().isEmpty()) {
                        out.add(chunk(Json.object().put("content", block.path("text").asText()), null));
                    }
                }
                case "content_block_delta" -> {
                    JsonNode d = j.path("delta");
                    switch (d.path("type").asText()) {
                        case "text_delta" -> out.add(chunk(Json.object().put("content", d.path("text").asText()), null));
                        case "input_json_delta" -> {
                            Integer toolIndex = blockToToolIndex.get(j.path("index").asInt());
                            if (toolIndex != null) {
                                ObjectNode delta = Json.object();
                                ObjectNode tc = delta.putArray("tool_calls").addObject();
                                tc.put("index", toolIndex);
                                tc.putObject("function").put("arguments", d.path("partial_json").asText());
                                out.add(chunk(delta, null));
                            }
                        }
                        default -> {
                            // thinking / signature deltas have no OpenAI equivalent and are dropped
                        }
                    }
                }
                case "message_delta" -> {
                    JsonNode u = j.path("usage");
                    if (u.has("output_tokens")) outputTokens = u.get("output_tokens").asLong();
                    String stop = j.path("delta").path("stop_reason").asText(null);
                    if (stop != null && !stop.isBlank()) {
                        finished = true;
                        out.add(chunk(Json.object(), mapStopReason(stop)));
                    }
                }
                case "message_stop" -> {
                    stopped = true;
                    if (!finished) throw new UpstreamException(502, "missing Anthropic stop_reason");
                    ObjectNode n = header();
                    n.putArray("choices");
                    n.set("usage", new Usage(inputTokens, outputTokens).toJson());
                    out.add(ChatChunk.of(n));
                }
                case "error" -> {
                    String errType = j.path("error").path("type").asText();
                    int status = "overloaded_error".equals(errType) ? 529 : 502;
                    throw new UpstreamException(status, data);
                }
                default -> {
                    // ping, content_block_stop
                }
            }
            return out;
        }

        static String mapStopReason(String stop) {
            return switch (stop) {
                case "max_tokens" -> "length";
                case "tool_use" -> "tool_calls";
                case "refusal" -> "content_filter";
                default -> "stop";
            };
        }

        private ObjectNode header() {
            ObjectNode n = Json.object();
            n.put("id", id);
            n.put("object", "chat.completion.chunk");
            n.put("created", created);
            n.put("model", model);
            return n;
        }

        private ChatChunk chunk(ObjectNode delta, String finishReason) {
            ObjectNode n = header();
            ObjectNode c = n.putArray("choices").addObject();
            c.put("index", 0);
            c.set("delta", delta);
            if (finishReason == null) c.putNull("finish_reason");
            else c.put("finish_reason", finishReason);
            return ChatChunk.of(n);
        }
    }
}
