package io.relaygate.usage;

/** One billable request. {@code estimated} is true when the upstream never reported usage (e.g. client cancelled). */
public record UsageEvent(long timestamp,
                         String requestId,
                         String tenantId,
                         String modelAlias,
                         String providerId,
                         String upstreamModel,
                         long promptTokens,
                         long completionTokens,
                         long ttftMillis,
                         long latencyMillis,
                         String status,
                         String cacheStatus,
                         boolean estimated) {
}
