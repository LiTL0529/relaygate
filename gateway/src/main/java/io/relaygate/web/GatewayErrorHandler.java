package io.relaygate.web;

import io.relaygate.common.Errors;
import io.relaygate.common.GatewayException;
import io.relaygate.common.Json;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebExceptionHandler;
import reactor.core.publisher.Mono;

/** Renders every error in the OpenAI error format, so OpenAI SDKs surface them correctly. */
@Component
@Order(-2)
public class GatewayErrorHandler implements WebExceptionHandler {
    private static final Logger log = LoggerFactory.getLogger(GatewayErrorHandler.class);

    @Override
    public Mono<Void> handle(ServerWebExchange exchange, Throwable ex) {
        ServerHttpResponse resp = exchange.getResponse();
        if (resp.isCommitted()) return Mono.error(ex);

        GatewayException g = map(ex);
        resp.setStatusCode(HttpStatus.valueOf(g.status()));
        resp.getHeaders().setContentType(MediaType.APPLICATION_JSON);
        g.headers().forEach(resp.getHeaders()::set);
        return resp.writeWith(Mono.just(resp.bufferFactory().wrap(Json.bytes(Errors.body(g)))));
    }

    private static GatewayException map(Throwable ex) {
        if (ex instanceof GatewayException g) return g;
        if (ex instanceof ResponseStatusException rse) {
            int status = rse.getStatusCode().value();
            String type = status < 500 ? "invalid_request_error" : "server_error";
            String reason = rse.getReason() != null ? rse.getReason() : rse.getMessage();
            return new GatewayException(status, type, null, reason);
        }
        log.error("unhandled error", ex);
        return new GatewayException(500, "server_error", null, "Internal gateway error");
    }
}
