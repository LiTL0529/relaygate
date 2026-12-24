package io.relaygate.ratelimit;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.relaygate.MutableClock;
import io.relaygate.metrics.GatewayMetrics;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import reactor.core.publisher.Flux;

import java.net.InetSocketAddress;
import java.net.Socket;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;
import static org.mockito.Mockito.mock;

/**
 * Runs when a Redis server is reachable at {@code relaygate.test.redis.host:relaygate.test.redis.port}
 * (or env {@code RELAYGATE_TEST_REDIS_HOST} / {@code RELAYGATE_TEST_REDIS_PORT}, defaulting to localhost:6379).
 */
@EnabledIf("redisAvailable")
class RedisRateLimiterTest {
    private static LettuceConnectionFactory factoryA;
    private static LettuceConnectionFactory factoryB;
    private static ReactiveStringRedisTemplate redisA;
    private static ReactiveStringRedisTemplate redisB;

    static String redisHost() {
        String prop = System.getProperty("relaygate.test.redis.host");
        if (prop != null && !prop.isBlank()) return prop;
        String env = System.getenv("RELAYGATE_TEST_REDIS_HOST");
        return env != null && !env.isBlank() ? env : "localhost";
    }

    static int redisPort() {
        String prop = System.getProperty("relaygate.test.redis.port");
        if (prop != null && !prop.isBlank()) return Integer.parseInt(prop);
        String env = System.getenv("RELAYGATE_TEST_REDIS_PORT");
        return env != null && !env.isBlank() ? Integer.parseInt(env) : 6379;
    }

    static boolean redisAvailable() {
        try (Socket s = new Socket()) {
            s.connect(new InetSocketAddress(redisHost(), redisPort()), 300);
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    @BeforeAll
    static void setUp() {
        factoryA = new LettuceConnectionFactory(redisHost(), redisPort());
        factoryA.afterPropertiesSet();
        factoryA.start();
        redisA = new ReactiveStringRedisTemplate(factoryA);

        factoryB = new LettuceConnectionFactory(redisHost(), redisPort());
        factoryB.afterPropertiesSet();
        factoryB.start();
        redisB = new ReactiveStringRedisTemplate(factoryB);
    }

    @AfterAll
    static void tearDown() {
        if (factoryA != null) factoryA.destroy();
        if (factoryB != null) factoryB.destroy();
    }

    @Test
    void luaScriptMatchesLocalSemanticsForSeparateRpmAndTpm() {
        MutableClock clock = new MutableClock(1_000_000);
        RedisRateLimiter limiter = new RedisRateLimiter(redisA, clock, false);
        String tenant = "it-" + UUID.randomUUID();
        Limits limits = new Limits(6000, 2);

        assertThat(limiter.acquireRequest(tenant, limits).block().allowed()).isTrue();
        assertThat(limiter.acquireRequest(tenant, limits).block().allowed()).isTrue();
        assertThat(limiter.acquireRequest(tenant, limits).block().allowed()).isFalse();

        assertThat(limiter.acquireTokens(tenant, limits, 5000).block().allowed()).isTrue();
        Decision d = limiter.acquireTokens(tenant, limits, 2000).block();
        assertThat(d.allowed()).isFalse();
        assertThat(d.retryAfterMillis()).isEqualTo(10_000);

        limiter.adjustTokens(tenant, limits, -4700).block(); // refund
        assertThat(limiter.acquireTokens(tenant, limits, 2000).block().allowed()).isTrue();
    }

    @Test
    void negativeBalanceExtendsTtlAndRefillsAt120sAnd150sWithoutBeingShortenedByRpm() {
        MutableClock clock = new MutableClock(2_000_000);
        RedisRateLimiter limiter = new RedisRateLimiter(redisA, clock, false);
        String tenant = "debt-" + UUID.randomUUID();
        Limits limits = new Limits(100, 100);

        // Drain full 100 TPM, then settle +150 extra cost -> balance = -150.
        assertThat(limiter.acquireTokens(tenant, limits, 100).block().allowed()).isTrue();
        limiter.adjustTokens(tenant, limits, 150).block();

        // Full refill needs 150s (+ 60s safety margin = 210s). Verify Redis PTTL protects past 150s.
        Duration ttlAfterDebt = redisA.getExpire(RedisRateLimiter.key(tenant)).block();
        assertThat(ttlAfterDebt).isNotNull();
        assertThat(ttlAfterDebt.toMillis()).as("TTL must exceed 150s full-refill time").isGreaterThan(150_000L);

        // Concurrent RPM write on the same hash key must NOT shorten the debt-protection TTL.
        assertThat(limiter.acquireRequest(tenant, limits).block().allowed()).isTrue();
        Duration ttlAfterRpm = redisA.getExpire(RedisRateLimiter.key(tenant)).block();
        assertThat(ttlAfterRpm).isNotNull();
        assertThat(ttlAfterRpm.toMillis()).as("RPM write must not shorten existing longer PTTL")
                .isGreaterThan(150_000L);

        // At +120s: -150 + 200 = 50 tokens available -> 51 rejected (600ms wait), proving exact balance 50.
        clock.advance(120_000);
        Decision at120 = limiter.acquireTokens(tenant, limits, 51).block();
        assertThat(at120.allowed()).isFalse();
        assertThat(at120.retryAfterMillis()).isEqualTo(600);

        // At +150s (30s more): -150 + 250 = 100 tokens (full) -> 100 allowed, next 1 rejected.
        clock.advance(30_000);
        assertThat(limiter.acquireTokens(tenant, limits, 100).block().allowed()).isTrue();
        Decision afterFull = limiter.acquireTokens(tenant, limits, 1).block();
        assertThat(afterFull.allowed()).isFalse();
        assertThat(afterFull.retryAfterMillis()).isEqualTo(600);

        // Separate key check for exact consumption of 50 at +120s.
        MutableClock clock2 = new MutableClock(3_000_000);
        RedisRateLimiter limiter2 = new RedisRateLimiter(redisA, clock2, false);
        String tenant2 = "debt2-" + UUID.randomUUID();
        assertThat(limiter2.acquireTokens(tenant2, limits, 100).block().allowed()).isTrue();
        limiter2.adjustTokens(tenant2, limits, 150).block();
        clock2.advance(120_000);
        assertThat(limiter2.acquireTokens(tenant2, limits, 50).block().allowed()).isTrue();
        assertThat(limiter2.acquireTokens(tenant2, limits, 1).block().allowed()).isFalse();
    }

    @Test
    void twoIndependentLimitersShareRedisAtomicallyForRpm50Under200ConcurrentRequests() throws Exception {
        MutableClock sharedClock = new MutableClock(5_000_000);
        RedisRateLimiter nodeA = new RedisRateLimiter(redisA, sharedClock, false);
        RedisRateLimiter nodeB = new RedisRateLimiter(redisB, sharedClock, false);

        String tenant = "cluster-" + UUID.randomUUID();
        Limits limits = new Limits(0, 50); // exactly 50 requests may pass at this instant

        int totalRequests = 200;
        int threads = 32;
        AtomicInteger allowedA = new AtomicInteger();
        AtomicInteger allowedB = new AtomicInteger();
        CyclicBarrier startGate = new CyclicBarrier(threads);
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                int workerId = t;
                futures.add(pool.submit(() -> {
                    startGate.await(5, TimeUnit.SECONDS);
                    for (int i = workerId; i < totalRequests; i += threads) {
                        if ((i & 1) == 0) {
                            if (nodeA.acquireRequest(tenant, limits).block().allowed()) allowedA.incrementAndGet();
                        } else {
                            if (nodeB.acquireRequest(tenant, limits).block().allowed()) allowedB.incrementAndGet();
                        }
                    }
                    return null;
                }));
            }
            for (Future<?> f : futures) f.get(15, TimeUnit.SECONDS);
        } finally {
            pool.shutdownNow();
        }

        assertThat(allowedA.get() + allowedB.get())
                .as("two independent RedisRateLimiters must jointly allow exactly 50 of 200 concurrent requests")
                .isEqualTo(50);
    }

    @Test
    void settlementFailureIsRecordedWithoutBlindRetry() {
        // Point to an unused local port to force Redis failure on adjustTokens.
        LettuceConnectionFactory broken = new LettuceConnectionFactory("127.0.0.1", 1);
        broken.afterPropertiesSet();
        broken.start();
        try {
            ReactiveStringRedisTemplate brokenTemplate = new ReactiveStringRedisTemplate(broken);
            SimpleMeterRegistry meters = new SimpleMeterRegistry();
            GatewayMetrics metrics = new GatewayMetrics(meters);
            RedisRateLimiter limiter = new RedisRateLimiter(brokenTemplate, new MutableClock(1_000_000), true, metrics);

            // Fail-open acquire still allows and increments rateLimitError metric.
            assertThat(limiter.acquireRequest("t-err", new Limits(100, 10)).block().allowed()).isTrue();
            assertThat(meters.find("relaygate.ratelimit.errors").counter().count()).isEqualTo(1.0);

            // Non-idempotent adjustTokens completes empty and records settle failure metric.
            limiter.adjustTokens("t-err", new Limits(100, 10), 50).block();
            assertThat(meters.find("relaygate.ratelimit.settle.failed").tag("tenant", "t-err").counter().count())
                    .isEqualTo(1.0);
        } finally {
            broken.destroy();
        }
    }

    @Test
    void settleTokensHandlesDeductedNotDeductedUnknownAndNeverInflatesBalance() {
        MutableClock clock = new MutableClock(6_000_000);
        Limits quota = new Limits(1000, 0);
        RedisRateLimiter realLimiter = new RedisRateLimiter(redisA, clock, true);

        // 1. DEDUCTED: balance 1000 -> reserve 73 (927) -> settle billable 15 (985) -> duplicate settle stays 985.
        String tDed = "d1-ded-" + UUID.randomUUID();
        Decision ded = realLimiter.acquireTokens(tDed, quota, 73).block();
        assertThat(ded.allowed()).isTrue();
        assertThat(ded.status()).isEqualTo(Decision.ReservationStatus.DEDUCTED);
        assertThat(ded.reservedTokens()).isEqualTo(73);
        realLimiter.settleTokens(tDed, quota, ded, 15).block();
        assertThat(tpmBalance(tDed)).isCloseTo(985.0, within(0.01));
        realLimiter.settleTokens(tDed, quota, ded, 15).block(); // idempotent repeat
        assertThat(tpmBalance(tDed)).isCloseTo(985.0, within(0.01));

        // 2. NOT_DEDUCTED (pre-dispatch error before Redis): balance starts at 10, billable=15 -> 10 - 15 = -5 (NEVER +68!).
        String tNotDed = "d1-nd-" + UUID.randomUUID();
        realLimiter.acquireTokens(tNotDed, quota, 990).block();
        assertThat(tpmBalance(tNotDed)).isCloseTo(10.0, within(0.01));
        ReactiveStringRedisTemplate preDispatchFault = mock(ReactiveStringRedisTemplate.class, inv -> {
            if ("execute".equals(inv.getMethod().getName()) && inv.getArgument(2).toString().contains("acquire_tpm")) {
                return Flux.error(new RuntimeException("not sent before dispatch"));
            }
            return inv.getMethod().invoke(redisA, inv.getArguments());
        });
        RedisRateLimiter faultLimiter = new RedisRateLimiter(preDispatchFault, clock, true);
        Decision nd = faultLimiter.acquireTokens(tNotDed, quota, 73).block();
        assertThat(nd.allowed()).isTrue();
        assertThat(nd.status()).isEqualTo(Decision.ReservationStatus.NOT_DEDUCTED);
        assertThat(nd.reservedTokens()).isZero();
        faultLimiter.settleTokens(tNotDed, quota, nd, 15).block();
        assertThat(tpmBalance(tNotDed)).as("consumption must not inflate balance when reserve failed").isCloseTo(-5.0, within(0.01));
        faultLimiter.settleTokens(tNotDed, quota, nd, 15).block(); // idempotent repeat
        assertThat(tpmBalance(tNotDed)).isCloseTo(-5.0, within(0.01));

        // 3a. UNKNOWN where Redis ACTUALLY executed acquire_tpm but reply timed out:
        // balance starts at 100 -> Redis deducts 73 (27), caller gets TimeoutException (UNKNOWN) -> settle 15 reconciles to 85.
        String tUnkExec = "d1-unk-exec-" + UUID.randomUUID();
        realLimiter.acquireTokens(tUnkExec, quota, 900).block(); // balance = 100
        ReactiveStringRedisTemplate timeoutAfterExec = mock(ReactiveStringRedisTemplate.class, inv -> {
            if ("execute".equals(inv.getMethod().getName()) && inv.getArgument(2).toString().contains("acquire_tpm")) {
                // Execute on real Redis first, then drop the reply as a timeout!
                ((Flux<?>) inv.getMethod().invoke(redisA, inv.getArguments())).blockLast();
                return Flux.error(new TimeoutException("reply lost after Redis execution"));
            }
            return inv.getMethod().invoke(redisA, inv.getArguments());
        });
        RedisRateLimiter unkExecLimiter = new RedisRateLimiter(timeoutAfterExec, clock, true);
        Decision unkExec = unkExecLimiter.acquireTokens(tUnkExec, quota, 73).block();
        assertThat(unkExec.status()).isEqualTo(Decision.ReservationStatus.UNKNOWN);
        assertThat(tpmBalance(tUnkExec)).isCloseTo(27.0, within(0.01)); // deducted on Redis
        unkExecLimiter.settleTokens(tUnkExec, quota, unkExec, 15).block();
        assertThat(tpmBalance(tUnkExec)).as("reconciled executed UNKNOWN reservation to exact net -15").isCloseTo(85.0, within(0.01));
        unkExecLimiter.settleTokens(tUnkExec, quota, unkExec, 15).block(); // idempotent repeat
        assertThat(tpmBalance(tUnkExec)).isCloseTo(85.0, within(0.01));

        // 3b. UNKNOWN where Redis NEVER executed acquire_tpm before timeout:
        // balance starts at 100 -> Redis untouched -> settle 15 post-charges 15 -> 85 (never refunds!).
        String tUnkDrop = "d1-unk-drop-" + UUID.randomUUID();
        realLimiter.acquireTokens(tUnkDrop, quota, 900).block(); // balance = 100
        ReactiveStringRedisTemplate timeoutBeforeExec = mock(ReactiveStringRedisTemplate.class, inv -> {
            if ("execute".equals(inv.getMethod().getName()) && inv.getArgument(2).toString().contains("acquire_tpm")) {
                return Flux.error(new TimeoutException("timed out before reaching Redis"));
            }
            return inv.getMethod().invoke(redisA, inv.getArguments());
        });
        RedisRateLimiter unkDropLimiter = new RedisRateLimiter(timeoutBeforeExec, clock, true);
        Decision unkDrop = unkDropLimiter.acquireTokens(tUnkDrop, quota, 73).block();
        assertThat(unkDrop.status()).isEqualTo(Decision.ReservationStatus.UNKNOWN);
        unkDropLimiter.settleTokens(tUnkDrop, quota, unkDrop, 15).block();
        assertThat(tpmBalance(tUnkDrop)).as("reconciled unexecuted UNKNOWN reservation to exact net -15").isCloseTo(85.0, within(0.01));
        unkDropLimiter.settleTokens(tUnkDrop, quota, unkDrop, 15).block(); // idempotent repeat
        assertThat(tpmBalance(tUnkDrop)).isCloseTo(85.0, within(0.01));
    }

    private double tpmBalance(String tenant) {
        Object val = redisA.opsForHash().get(RedisRateLimiter.key(tenant), "tpm:t").block();
        assertThat(val).isNotNull();
        return Double.parseDouble(val.toString());
    }

    private String reservationMarker(String tenant, String resId) {
        return redisA.opsForValue().get(RedisRateLimiter.reservationKey(tenant, resId)).block();
    }

    @Test
    void acquireTpmIsIdempotentUnderReplayAndOutOfOrderLateArrival() {
        MutableClock clock = new MutableClock(7_000_000);
        Limits quota = new Limits(1000, 0);
        RedisRateLimiter limiter = new RedisRateLimiter(redisA, clock, false);

        // 1. Control: acquire(73) -> settle(15) -> settle(15) => balance 985, marker S
        String tControl = "ord-ctl-" + UUID.randomUUID();
        Decision c1 = limiter.acquireTokens(tControl, quota, 73, "r1").block();
        assertThat(c1.reservedTokens()).isEqualTo(73);
        limiter.settleTokens(tControl, quota, c1, 15).block();
        limiter.settleTokens(tControl, quota, c1, 15).block();
        assertThat(tpmBalance(tControl)).isCloseTo(985.0, within(0.01));
        assertThat(reservationMarker(tControl, "r1")).isEqualTo("S");

        // 2. Late out-of-order: settle(15) first (from fail-open) -> late acquire(73) => balance stays 985, marker S
        String tLate = "ord-late-" + UUID.randomUUID();
        Decision unreserved = Decision.failOpenNotDeducted("r1");
        limiter.settleTokens(tLate, quota, unreserved, 15).block();
        assertThat(tpmBalance(tLate)).isCloseTo(985.0, within(0.01));
        Decision lateAcquire = limiter.acquireTokens(tLate, quota, 73, "r1").block();
        assertThat(lateAcquire.allowed()).isTrue();
        assertThat(lateAcquire.reservedTokens()).isZero();
        assertThat(tpmBalance(tLate)).as("late acquire after settlement must not deduct again").isCloseTo(985.0, within(0.01));
        assertThat(reservationMarker(tLate, "r1")).isEqualTo("S");

        // 3. Replayed acquire: acquire(73) -> duplicate acquire(73) -> settle(15) => balance 985, marker S
        String tRepeat = "ord-rep-" + UUID.randomUUID();
        Decision first = limiter.acquireTokens(tRepeat, quota, 73, "r1").block();
        Decision duplicate = limiter.acquireTokens(tRepeat, quota, 73, "r1").block();
        assertThat(first.reservedTokens()).isEqualTo(73);
        assertThat(duplicate.reservedTokens()).isEqualTo(73);
        assertThat(tpmBalance(tRepeat)).as("duplicate acquire must not double-deduct").isCloseTo(927.0, within(0.01));
        limiter.settleTokens(tRepeat, quota, duplicate, 15).block();
        assertThat(tpmBalance(tRepeat)).isCloseTo(985.0, within(0.01));
        assertThat(reservationMarker(tRepeat, "r1")).isEqualTo("S");
    }
}
