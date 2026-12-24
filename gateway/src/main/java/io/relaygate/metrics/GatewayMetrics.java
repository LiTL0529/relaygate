package io.relaygate.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.ToDoubleFunction;

/** All gateway meters. Meters are cached per tag set to keep the hot path allocation-free. */
@Component
public class GatewayMetrics {
    private final MeterRegistry registry;
    private final AtomicInteger activeRequests = new AtomicInteger();
    private final ConcurrentHashMap<String, Timer> timers = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Counter> counters = new ConcurrentHashMap<>();

    public GatewayMetrics(MeterRegistry registry) {
        this.registry = registry;
        Gauge.builder("relaygate.requests.active", activeRequests, AtomicInteger::get)
                .description("Requests currently streaming from upstream").register(registry);
    }

    public <T> void gauge(String name, T obj, ToDoubleFunction<T> fn) {
        Gauge.builder(name, obj, fn).register(registry);
    }

    public void requestStarted() {
        activeRequests.incrementAndGet();
    }

    public void requestFinished() {
        activeRequests.decrementAndGet();
    }

    public int activeRequests() {
        return activeRequests.get();
    }

    public void ttft(String provider, long nanos) {
        timer("relaygate.upstream.ttft", "provider", provider).record(nanos, TimeUnit.NANOSECONDS);
    }

    public void request(String model, String status, long nanos) {
        timer("relaygate.request.duration", "model", model, "status", status).record(nanos, TimeUnit.NANOSECONDS);
    }

    public void tokens(String tenant, long prompt, long completion) {
        counter("relaygate.tokens", "tenant", tenant, "type", "prompt").increment(prompt);
        counter("relaygate.tokens", "tenant", tenant, "type", "completion").increment(completion);
    }

    public void upstreamError(String provider, String reason) {
        counter("relaygate.upstream.errors", "provider", provider, "reason", reason).increment();
    }

    public void failover(String fromDeployment) {
        counter("relaygate.failover", "from", fromDeployment).increment();
    }

    public void cache(String result) {
        counter("relaygate.cache", "result", result).increment();
    }

    public void rateLimited(String tenant) {
        rateLimited(tenant, "unknown");
    }

    public void rateLimited(String tenant, String dimension) {
        counter("relaygate.ratelimit.rejected", "tenant", tenant, "dimension", dimension).increment();
    }

    public void rateLimitError(String tenant, String mode) {
        counter("relaygate.ratelimit.errors", "tenant", tenant, "mode", mode).increment();
    }

    public void rateLimitSettleFailed(String tenant) {
        counter("relaygate.ratelimit.settle.failed", "tenant", tenant).increment();
    }

    public void usageDropped() {
        counter("relaygate.usage.dropped").increment();
    }

    public void usageWritten(int n) {
        counter("relaygate.usage.written").increment(n);
    }

    private Timer timer(String name, String... tags) {
        return timers.computeIfAbsent(key(name, tags), k -> Timer.builder(name).tags(tags)
                .publishPercentileHistogram()
                .minimumExpectedValue(Duration.ofMillis(1))
                .maximumExpectedValue(Duration.ofMinutes(5))
                .register(registry));
    }

    private Counter counter(String name, String... tags) {
        return counters.computeIfAbsent(key(name, tags), k -> Counter.builder(name).tags(tags).register(registry));
    }

    private static String key(String name, String... tags) {
        return tags.length == 0 ? name : name + "|" + String.join("|", tags);
    }
}
