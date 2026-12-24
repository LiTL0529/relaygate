package io.relaygate.mock;

/**
 * @param ttftMs              delay before the first frame (role frame)
 * @param jitterMs            random extra delay added to ttftMs (0..jitter)
 * @param firstContentDelayMs extra delay between the opening role frame and the first content token
 * @param tokensPerSecond     output speed; <= 0 means emit everything at once
 * @param outputTokens        tokens per response
 * @param tokensPerChunk      tokens packed into one SSE chunk
 * @param failureRate         probability (0..1) of failing the request before the first byte
 * @param failStatus          HTTP status used for injected failures
 */
public record MockSettings(long ttftMs, long jitterMs, long firstContentDelayMs, double tokensPerSecond,
                           int outputTokens, int tokensPerChunk, double failureRate, int failStatus) {
    public static MockSettings defaults() {
        return new MockSettings(
                Long.parseLong(env("MOCK_TTFT_MS", "200")),
                Long.parseLong(env("MOCK_JITTER_MS", "50")),
                Long.parseLong(env("MOCK_FIRST_CONTENT_DELAY_MS", "0")),
                Double.parseDouble(env("MOCK_TOKENS_PER_SECOND", "50")),
                Integer.parseInt(env("MOCK_OUTPUT_TOKENS", "100")),
                Integer.parseInt(env("MOCK_TOKENS_PER_CHUNK", "1")),
                Double.parseDouble(env("MOCK_FAILURE_RATE", "0")),
                Integer.parseInt(env("MOCK_FAIL_STATUS", "503")));
    }

    private static String env(String k, String def) {
        String v = System.getenv(k);
        return v == null || v.isBlank() ? def : v;
    }
}
