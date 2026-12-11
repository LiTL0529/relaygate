package io.relaygate.config;

/** Wire protocol spoken by an upstream provider. */
public enum ProviderType {
    /** OpenAI Chat Completions compatible (OpenAI, DeepSeek, Qwen/DashScope, Doubao/Ark, Moonshot, vLLM ...). */
    OPENAI,
    /** Anthropic Messages API. Requests and SSE events are translated to/from the OpenAI format. */
    ANTHROPIC
}
