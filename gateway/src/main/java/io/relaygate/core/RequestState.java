package io.relaygate.core;

import io.relaygate.protocol.ChatChunk;
import io.relaygate.protocol.ChunkAggregator;
import io.relaygate.protocol.TokenEstimator;
import io.relaygate.protocol.Usage;
import io.relaygate.ratelimit.Decision;
import io.relaygate.routing.DeploymentState;

/** Mutable per-request bookkeeping. Reactor delivers onNext serially, so no locking is needed. */
final class RequestState {
    final String requestId;
    final long startNanos = System.nanoTime();
    final long estimatedPrompt;
    final Decision tokenDecision;
    /** Only present when the response will be cached; otherwise nothing is buffered. */
    final ChunkAggregator aggregator;
    final TokenEstimator.Counter completionCounter = new TokenEstimator.Counter();

    volatile DeploymentState servedBy;
    volatile long ttftNanos = -1;
    volatile Usage usage;
    volatile boolean anyChunk;

    RequestState(String requestId, long estimatedPrompt, Decision tokenDecision, boolean aggregate) {
        this.requestId = requestId;
        this.estimatedPrompt = estimatedPrompt;
        this.tokenDecision = tokenDecision;
        this.aggregator = aggregate ? new ChunkAggregator() : null;
    }

    void onFirstChunk(DeploymentState d, long ttft) {
        servedBy = d;
        ttftNanos = ttft;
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
