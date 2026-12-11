package io.relaygate.cache;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.relaygate.common.Json;
import io.relaygate.protocol.ChatRequest;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.List;

/**
 * Cache keys. Every key starts with the tenant id: a response produced for one tenant's prompt must never be
 * served to another tenant, even for an identical prompt (prompts and answers may contain private data).
 */
public final class CacheKeys {
    /** Fields that change transport, not the answer. */
    private static final List<String> TRANSPORT_FIELDS = List.of("stream", "stream_options", "user", "metadata", "store");

    private CacheKeys() {
    }

    public static String exactKey(String tenant, ChatRequest req) {
        ObjectNode n = req.body().deepCopy();
        TRANSPORT_FIELDS.forEach(n::remove);
        return "x:" + tenant + ":" + sha256(canonical(n));
    }

    /**
     * Semantic lookups compare only the <em>last user message</em>; everything else (system prompt, earlier
     * turns, tools, sampling params, model) must match exactly, so it goes into the partition key.
     */
    public static String semanticPartition(String tenant, ChatRequest req) {
        ObjectNode n = req.body().deepCopy();
        TRANSPORT_FIELDS.forEach(n::remove);
        ArrayNode msgs = (ArrayNode) n.get("messages");
        msgs.remove(msgs.size() - 1);
        return "s:" + tenant + ":" + sha256(canonical(n));
    }

    /** JSON with object keys sorted recursively, so key order in the client's JSON does not matter. */
    public static String canonical(JsonNode node) {
        return Json.write(sort(node));
    }

    private static JsonNode sort(JsonNode node) {
        if (node.isObject()) {
            List<String> names = new ArrayList<>();
            Iterator<String> it = node.fieldNames();
            it.forEachRemaining(names::add);
            names.sort(null);
            ObjectNode out = Json.object();
            for (String name : names) out.set(name, sort(node.get(name)));
            return out;
        }
        if (node.isArray()) {
            ArrayNode out = Json.array();
            node.forEach(e -> out.add(sort(e)));
            return out;
        }
        return node;
    }

    static String sha256(String s) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(s.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
