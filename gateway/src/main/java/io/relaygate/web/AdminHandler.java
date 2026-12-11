package io.relaygate.web;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.relaygate.common.Json;
import io.relaygate.routing.DeploymentState;
import io.relaygate.routing.ModelRouter;
import io.relaygate.usage.UsageRepository;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.time.Clock;
import java.time.Duration;

@Component
public class AdminHandler {
    private final ModelRouter router;
    private final UsageRepository usage;
    private final Clock clock;

    public AdminHandler(ModelRouter router, UsageRepository usage, Clock clock) {
        this.router = router;
        this.usage = usage;
        this.clock = clock;
    }

    /** Live state of every deployment: breaker, in-flight, EWMA TTFT. */
    public Mono<ServerResponse> deployments(ServerRequest request) {
        ArrayNode arr = Json.array();
        for (DeploymentState d : router.all()) {
            ObjectNode n = arr.addObject();
            n.put("id", d.deployment().id());
            n.put("alias", d.deployment().alias());
            n.put("provider", d.deployment().providerId());
            n.put("model", d.deployment().model());
            n.put("weight", d.deployment().weight());
            n.put("breaker", d.breaker().state().name());
            n.put("windowFailureRate", d.breaker().failureRate());
            n.put("inflight", d.inflight().get());
            n.put("ewmaTtftMs", Math.round(d.ewmaTtftMillis() * 10) / 10.0);
            n.put("successes", d.successes());
            n.put("failures", d.failures());
        }
        return ServerResponse.ok().contentType(MediaType.APPLICATION_JSON).bodyValue(arr);
    }

    /** Per tenant/model usage between {@code from} and {@code to} (epoch millis), default the last 24h. */
    public Mono<ServerResponse> usage(ServerRequest request) {
        long to = request.queryParam("to").map(Long::parseLong).orElse(clock.millis());
        long from = request.queryParam("from").map(Long::parseLong).orElse(to - Duration.ofDays(1).toMillis());
        return Mono.fromCallable(() -> usage.summarize(from, to))
                .subscribeOn(Schedulers.boundedElastic())
                .flatMap(rows -> {
                    ObjectNode root = Json.object();
                    root.put("from", from);
                    root.put("to", to);
                    root.set("rows", Json.MAPPER.valueToTree(rows));
                    return ServerResponse.ok().contentType(MediaType.APPLICATION_JSON).bodyValue(root);
                });
    }
}
