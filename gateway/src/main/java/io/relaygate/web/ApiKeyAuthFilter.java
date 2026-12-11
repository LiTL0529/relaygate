package io.relaygate.web;

import io.relaygate.auth.ApiKeyRegistry;
import io.relaygate.auth.Tenant;
import io.relaygate.common.GatewayException;
import io.relaygate.config.RelayGateProperties;
import org.springframework.http.HttpHeaders;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Optional;

/** Authenticates {@code /v1/**} with tenant API keys and {@code /admin/**} with the admin key. */
@Component
public class ApiKeyAuthFilter implements WebFilter {
    public static final String TENANT_ATTR = "relaygate.tenant";

    private final ApiKeyRegistry registry;
    private final String adminKey;

    public ApiKeyAuthFilter(ApiKeyRegistry registry, RelayGateProperties props) {
        this.registry = registry;
        this.adminKey = props.adminKey();
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        String path = exchange.getRequest().getPath().value();
        HttpHeaders headers = exchange.getRequest().getHeaders();
        if (path.startsWith("/v1/")) {
            String key = bearer(headers);
            if (key == null) key = headers.getFirst("x-api-key");
            Optional<Tenant> tenant = registry.resolve(key);
            if (tenant.isEmpty()) return Mono.error(GatewayException.unauthorized());
            exchange.getAttributes().put(TENANT_ATTR, tenant.get());
        } else if (path.startsWith("/admin/")) {
            if (adminKey == null || adminKey.isBlank()) {
                return Mono.error(GatewayException.forbidden("admin API is disabled (relaygate.admin-key not set)"));
            }
            String key = bearer(headers);
            if (key == null || !MessageDigest.isEqual(key.getBytes(StandardCharsets.UTF_8), adminKey.getBytes(StandardCharsets.UTF_8))) {
                return Mono.error(GatewayException.unauthorized());
            }
        }
        return chain.filter(exchange);
    }

    private static String bearer(HttpHeaders headers) {
        String auth = headers.getFirst(HttpHeaders.AUTHORIZATION);
        if (auth == null || !auth.regionMatches(true, 0, "Bearer ", 0, 7)) return null;
        return auth.substring(7).trim();
    }
}
