package io.relaygate.provider;

import io.relaygate.config.RelayGateProperties.ProviderProps;
import io.relaygate.protocol.ChatChunk;
import io.relaygate.protocol.ChatRequest;
import reactor.core.publisher.Flux;

/**
 * Speaks one upstream wire protocol and always yields OpenAI-format chunks.
 * <p>
 * Contract: failures that happen before the first chunk (connect error, non-2xx status) are signalled as
 * {@code onError} <em>before</em> any {@code onNext}, which is what lets the gateway fail over transparently.
 */
public interface ProviderAdapter {
    Flux<ChatChunk> stream(ProviderProps provider, String upstreamModel, ChatRequest request);
}
