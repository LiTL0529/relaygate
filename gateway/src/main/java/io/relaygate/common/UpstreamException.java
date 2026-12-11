package io.relaygate.common;

/** A non-2xx response (or an in-stream error event) from an upstream provider. */
public class UpstreamException extends RuntimeException {
    private final int status;
    private final String body;

    public UpstreamException(int status, String body) {
        super("upstream returned " + status + ": " + Json.abbreviate(body));
        this.status = status;
        this.body = body;
    }

    public int status() {
        return status;
    }

    public String body() {
        return body;
    }

    /**
     * 400/422 means the request itself is bad: retrying on another deployment would fail the same way,
     * and the deployment is healthy, so it must not count against its circuit breaker.
     */
    public boolean isClientError() {
        return status == 400 || status == 413 || status == 422;
    }
}
