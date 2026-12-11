package io.relaygate.routing;

import io.relaygate.common.GatewayException;
import io.relaygate.config.RelayGateProperties;
import io.relaygate.config.RelayGateProperties.DeploymentProps;
import io.relaygate.config.RelayGateProperties.ModelProps;
import io.relaygate.config.RoutingStrategy;
import io.relaygate.provider.ProviderRegistry;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

/** Maps a public model alias to an ordered list of deployments to try. */
@Component
public class ModelRouter {
    private record Entry(RoutingStrategy strategy, List<DeploymentState> deployments) {
    }

    private final Map<String, Entry> models = new LinkedHashMap<>();
    private final Clock clock;

    public ModelRouter(RelayGateProperties props, ProviderRegistry providers, Clock clock) {
        this.clock = clock;
        RelayGateProperties.BreakerProps b = props.breaker();
        for (ModelProps m : props.models()) {
            if (m.deployments().isEmpty()) throw new IllegalStateException("model '" + m.name() + "' has no deployments");
            List<DeploymentState> states = new ArrayList<>();
            for (DeploymentProps d : m.deployments()) {
                if (!providers.exists(d.provider())) {
                    throw new IllegalStateException("model '" + m.name() + "' references unknown provider '" + d.provider() + "'");
                }
                Deployment dep = new Deployment(m.name() + "/" + d.provider() + "/" + d.model(), m.name(), d.provider(), d.model(), Math.max(1, d.weight()));
                states.add(new DeploymentState(dep, new CircuitBreaker(b.windowSize(), b.minCalls(), b.failureRateThreshold(), b.openDuration().toMillis())));
            }
            models.put(m.name(), new Entry(m.strategy(), List.copyOf(states)));
        }
    }

    public void requireModel(String alias) {
        if (!models.containsKey(alias)) throw GatewayException.modelNotFound(alias);
    }

    /** Ordered candidates for one request. Deployments whose breaker is open are skipped. */
    public List<DeploymentState> plan(String alias) {
        Entry e = models.get(alias);
        if (e == null) throw GatewayException.modelNotFound(alias);
        long now = clock.millis();
        List<DeploymentState> available = new ArrayList<>(e.deployments().size());
        for (DeploymentState d : e.deployments()) {
            if (d.breaker().isAvailable(now)) available.add(d);
        }
        if (available.isEmpty()) throw GatewayException.noHealthyUpstream(alias);
        if (available.size() == 1) return available;
        return switch (e.strategy()) {
            case WEIGHTED -> weightedOrder(available);
            case LEAST_LATENCY -> leastLatencyOrder(available);
        };
    }

    /** Efraimidis-Spirakis: key = U^(1/w), sort descending == weighted sampling without replacement. */
    static List<DeploymentState> weightedOrder(List<DeploymentState> in) {
        ThreadLocalRandom rnd = ThreadLocalRandom.current();
        record Keyed(DeploymentState d, double key) {
        }
        List<Keyed> keyed = new ArrayList<>(in.size());
        for (DeploymentState d : in) keyed.add(new Keyed(d, Math.pow(rnd.nextDouble(), 1.0 / d.deployment().weight())));
        keyed.sort(Comparator.comparingDouble(Keyed::key).reversed());
        List<DeploymentState> out = new ArrayList<>(in.size());
        for (Keyed k : keyed) out.add(k.d());
        return out;
    }

    static List<DeploymentState> leastLatencyOrder(List<DeploymentState> in) {
        ThreadLocalRandom rnd = ThreadLocalRandom.current();
        record Scored(DeploymentState d, double score, double tie) {
        }
        List<Scored> scored = new ArrayList<>(in.size());
        for (DeploymentState d : in) scored.add(new Scored(d, d.score(), rnd.nextDouble()));
        scored.sort(Comparator.comparingDouble(Scored::score).thenComparingDouble(Scored::tie));
        List<DeploymentState> out = new ArrayList<>(in.size());
        for (Scored s : scored) out.add(s.d());
        return out;
    }

    public Collection<String> aliases() {
        return models.keySet();
    }

    public List<DeploymentState> all() {
        List<DeploymentState> out = new ArrayList<>();
        models.values().forEach(e -> out.addAll(e.deployments()));
        return out;
    }
}
