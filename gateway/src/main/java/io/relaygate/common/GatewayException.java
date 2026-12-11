package io.relaygate.common;

import java.util.Map;

/**
 * An error that is rendered to the client in the OpenAI error format:
 * {@code {"error": {"message": ..., "type": ..., "code": ...}}}.
 */
public class GatewayException extends RuntimeException {
    private final int status;
    private final String type;
    private final String code;
    private final Map<String, String> headers;

    public GatewayException(int status, String type, String code, String message, Map<String, String> headers, Throwable cause) {
        super(message, cause);
        this.status = status;
        this.type = type;
        this.code = code;
        this.headers = headers == null ? Map.of() : headers;
    }

    public GatewayException(int status, String type, String code, String message) {
        this(status, type, code, message, Map.of(), null);
    }

    public static GatewayException badRequest(String message) {
        return new GatewayException(400, "invalid_request_error", null, message);
    }

    public static GatewayException unauthorized() {
        return new GatewayException(401, "authentication_error", "invalid_api_key", "Invalid or missing API key");
    }

    public static GatewayException forbidden(String message) {
        return new GatewayException(403, "permission_error", null, message);
    }

    public static GatewayException modelNotFound(String model) {
        return new GatewayException(404, "invalid_request_error", "model_not_found",
                "The model '" + model + "' does not exist or is not routed by this gateway");
    }

    public static GatewayException rateLimited(long retryAfterMillis) {
        long seconds = Math.max(1, (retryAfterMillis + 999) / 1000);
        return new GatewayException(429, "rate_limit_error", "rate_limit_exceeded",
                "Rate limit exceeded for this tenant, retry after " + seconds + "s",
                Map.of("Retry-After", Long.toString(seconds)), null);
    }

    public static GatewayException noHealthyUpstream(String model) {
        return new GatewayException(503, "upstream_error", "no_healthy_upstream",
                "All upstream deployments of '" + model + "' are unavailable (circuit open)");
    }

    public static GatewayException upstreamFailed(Throwable cause) {
        if (cause instanceof GatewayException ge) return ge;
        if (cause instanceof UpstreamException ue && ue.isClientError()) {
            return new GatewayException(ue.status(), "invalid_request_error", "upstream_rejected",
                    "Upstream rejected the request: " + Json.abbreviate(ue.body()), Map.of(), cause);
        }
        return new GatewayException(502, "upstream_error", "upstream_failed",
                "Upstream request failed: " + describe(cause), Map.of(), cause);
    }

    private static String describe(Throwable t) {
        String m = t.getMessage();
        return t.getClass().getSimpleName() + (m == null ? "" : ": " + Json.abbreviate(m));
    }

    public int status() {
        return status;
    }

    public String type() {
        return type;
    }

    public String code() {
        return code;
    }

    public Map<String, String> headers() {
        return headers;
    }
}
