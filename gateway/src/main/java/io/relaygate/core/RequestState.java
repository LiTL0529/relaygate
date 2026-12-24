package io.relaygate.core;

import io.relaygate.protocol.ChatChunk;
import io.relaygate.protocol.ChunkAggregator;
import io.relaygate.protocol.TokenEstimator;
import io.relaygate.protocol.Usage;
import io.relaygate.routing.DeploymentState;

/** Mutable per-request bookkeeping. Reactor delivers onNext serially, so no locking is needed. */
final class RequestState {
    final String requestId;
    final long startNanos = System.nanoTime();
    final long estimatedPrompt;
    final long reserved;
    /** Only present when the response will be cached; otherwise nothing is buffered. */
    final ChunkAggregator aggregator;
    final TokenEstimator.Counter completionCounter = new TokenEstimator.Counter();

    volatile DeploymentState servedBy;
    /** Upstream first SSE chunk latency (including empty role frames). */
    volatile long firstFrameNanos = -1;
    /** Upstream first non-empty delta.content latency. */
    volatile long firstContentNanos = -1;
    /** Upstream first non-empty delta.tool_calls latency. */
    volatile long firstToolCallNanos = -1;
    volatile Usage usage;
    volatile boolean anyChunk;

    RequestState(String requestId, long estimatedPrompt, long reserved, boolean aggregate) {
        this.requestId = requestId;
        this.estimatedPrompt = estimatedPrompt;
        this.reserved = reserved;
        this.aggregator = aggregate ? new ChunkAggregator() : null;
    }

    void onFirstFrame(DeploymentState d, long nanos) {
        servedBy = d;
        firstFrameNanos = nanos;
    }

    void onFirstContent(long nanos) {
        if (firstContentNanos < 0) firstContentNanos = nanos;
    }

    void onFirstToolCall(long nanos) {
        if (firstToolCallNanos < 0) firstToolCallNanos = nanos;
    }

    /**
     * Time to first meaningful output token (first non-empty content or first tool call delta, whichever arrives
     * first), or -1 if the stream never emitted content or tool deltas. Persisted to {@code usage_log.ttft_ms}.
     */
    long ttftNanos() {
        if (firstContentNanos >= 0 && firstToolCallNanos >= 0) {
            return Math.min(firstContentNanos, firstToolCallNanos);
        }
        return firstContentNanos >= 0 ? firstContentNanos : firstToolCallNanos;
    }

    void onChunk(ChatChunk c) {
        anyChunk = true;
        Usage u = c.usage();
        if (u != null) usage = u;
        String text = c.deltaText();
        if (text != null) completionCounter.add(text);
        if (aggregator != null) aggregator.accept(c);
    }

    /** Tokens to bill: upstream-reported usage when available, otherwise an estimate of what was produced. */
    long billableTokens() {
        if (usage != null) return usage.total();
        if (!anyChunk) return 0;
        return estimatedPrompt + completionCounter.tokens();
    }
}
