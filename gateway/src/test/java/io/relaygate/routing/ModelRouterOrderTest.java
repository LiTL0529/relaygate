package io.relaygate.routing;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class ModelRouterOrderTest {

    private static DeploymentState dep(String id, int weight) {
        return new DeploymentState(new Deployment(id, "m", "p", id, weight), new CircuitBreaker(10, 5, 0.5, 1000));
    }

    @Test
    void weightedOrderRespectsWeights() {
        DeploymentState heavy = dep("heavy", 9);
        DeploymentState light = dep("light", 1);
        int heavyFirst = 0;
        for (int i = 0; i < 10_000; i++) {
            if (ModelRouter.weightedOrder(List.of(heavy, light)).get(0) == heavy) heavyFirst++;
        }
        assertThat(heavyFirst).isBetween(8700, 9300);
    }

    @Test
    void leastLatencyPrefersFastAndPenalisesLoad() {
        DeploymentState fast = dep("fast", 1);
        DeploymentState slow = dep("slow", 1);
        fast.recordTtft(100_000_000L);  // 100ms
        slow.recordTtft(300_000_000L);  // 300ms
        assertThat(ModelRouter.leastLatencyOrder(List.of(slow, fast)).get(0)).isSameAs(fast);

        fast.inflight().set(5); // 100 * 6 = 600 > 300 * 1
        assertThat(ModelRouter.leastLatencyOrder(List.of(slow, fast)).get(0)).isSameAs(slow);
    }

    @Test
    void unknownLatencyIsExploredFirst() {
        DeploymentState known = dep("known", 1);
        known.recordTtft(50_000_000L);
        DeploymentState fresh = dep("fresh", 1);
        assertThat(ModelRouter.leastLatencyOrder(List.of(known, fresh)).get(0)).isSameAs(fresh);
    }
}
