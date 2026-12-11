package io.relaygate.ratelimit;

import io.relaygate.MutableClock;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;

import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/** Runs only when a Redis server is reachable on localhost:6379. */
@EnabledIf("redisAvailable")
class RedisRateLimiterTest {
    private static LettuceConnectionFactory factory;
    private static ReactiveStringRedisTemplate redis;

    static boolean redisAvailable() {
        try (Socket s = new Socket()) {
            s.connect(new InetSocketAddress("localhost", 6379), 300);
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    @BeforeAll
    static void setUp() {
        factory = new LettuceConnectionFactory("localhost", 6379);
        factory.afterPropertiesSet();
        factory.start();
        redis = new ReactiveStringRedisTemplate(factory);
    }

    @AfterAll
    static void tearDown() {
        factory.destroy();
    }

    @Test
    void luaScriptMatchesLocalSemantics() {
        MutableClock clock = new MutableClock(1_000_000);
        RedisRateLimiter limiter = new RedisRateLimiter(redis, clock, false);
        String tenant = "it-" + UUID.randomUUID();
        Limits limits = new Limits(6000, 1000);

        assertThat(limiter.acquire(tenant, limits, 5000).block().allowed()).isTrue();
        Decision d = limiter.acquire(tenant, limits, 2000).block();
        assertThat(d.allowed()).isFalse();
        assertThat(d.retryAfterMillis()).isEqualTo(10_000);

        limiter.adjust(tenant, limits, -4700).block();  // refund
        assertThat(limiter.acquire(tenant, limits, 2000).block().allowed()).isTrue();
    }

    @Test
    void atomicUnderConcurrency() throws Exception {
        RedisRateLimiter limiter = new RedisRateLimiter(redis, new MutableClock(5_000_000), false);
        String tenant = "it-" + UUID.randomUUID();
        Limits limits = new Limits(0, 50); // exactly 50 requests may pass in this instant
        AtomicInteger allowed = new AtomicInteger();
        try (ExecutorService pool = Executors.newFixedThreadPool(32)) {
            for (int i = 0; i < 200; i++) {
                pool.submit(() -> {
                    if (limiter.acquire(tenant, limits, 1).block().allowed()) allowed.incrementAndGet();
                });
            }
        }
        assertThat(allowed.get()).isEqualTo(50);
    }
}
