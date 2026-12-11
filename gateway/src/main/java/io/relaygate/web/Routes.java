package io.relaygate.web;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.RouterFunctions;
import org.springframework.web.reactive.function.server.ServerResponse;

@Configuration
public class Routes {
    @Bean
    public RouterFunction<ServerResponse> relayGateRoutes(ChatHandler chat, AdminHandler admin) {
        return RouterFunctions.route()
                .POST("/v1/chat/completions", chat::completions)
                .GET("/v1/models", chat::models)
                .GET("/admin/deployments", admin::deployments)
                .GET("/admin/usage", admin::usage)
                .build();
    }
}
