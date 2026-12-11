package io.relaygate.common;

import com.fasterxml.jackson.databind.node.ObjectNode;

public final class Errors {
    private Errors() {
    }

    public static ObjectNode body(String message, String type, String code) {
        ObjectNode root = Json.object();
        ObjectNode err = root.putObject("error");
        err.put("message", message);
        err.put("type", type);
        if (code == null) err.putNull("code");
        else err.put("code", code);
        return root;
    }

    public static ObjectNode body(GatewayException e) {
        return body(e.getMessage(), e.type(), e.code());
    }
}
