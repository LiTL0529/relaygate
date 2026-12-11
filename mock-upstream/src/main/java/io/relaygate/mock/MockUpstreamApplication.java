package io.relaygate.mock;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.RouterFunctions;
import org.springframework.web.reactive.function.server.ServerResponse;

/**
 * A fake LLM provider for load tests and demos. Speaks the OpenAI Chat Completions API, the Anthropic Messages API
 * and the OpenAI embeddings API, with configurable time-to-first-token, token rate and failure injection.
 * Real APIs cost money and have their own rate limits, which would make the gateway's numbers meaningless.
 */
@SpringBootApplication
public class MockUpstreamApplication {
    public static void main(String[] args) {
        SpringApplication.run(MockUpstreamApplication.class, args);
    }

    @Bean
    public RouterFunction<ServerResponse> mockRoutes(MockHandler h) {
        return RouterFunctions.route()
                .POST("/v1/chat/completions", h::chatCompletions)
                .POST("/v1/messages", h::anthropicMessages)
                .POST("/v1/embeddings", h::embeddings)
                .GET("/mock/config", h::getConfig)
                .POST("/mock/config", h::setConfig)
                .GET("/mock/stats", h::stats)
                .build();
    }
}
