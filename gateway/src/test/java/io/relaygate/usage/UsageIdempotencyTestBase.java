package io.relaygate.usage;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.relaygate.config.RelayGateProperties;
import io.relaygate.config.RelayGateProperties.UsageProps;
import io.relaygate.metrics.GatewayMetrics;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.dao.TransientDataAccessResourceException;
import org.springframework.jdbc.core.JdbcTemplate;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Shared verification suite executed identically against H2 (MySQL mode) and a real isolated MySQL instance.
 */
abstract class UsageIdempotencyTestBase {

    protected abstract JdbcTemplate jdbc();

    protected abstract String freshSchemaSql();

    protected abstract String legacySchemaSql();

    protected UsageRepository repo;

    @BeforeEach
    void resetFreshTable() {
        jdbc().execute("DROP TABLE IF EXISTS usage_log");
        for (String stmt : freshSchemaSql().split(";")) {
            String trimmed = stmt.trim();
            if (!trimmed.isEmpty()) jdbc().execute(trimmed);
        }
        repo = new UsageRepository(jdbc());
    }

    private static UsageEvent event(String eventId, String requestId, String tenant, long prompt, long completion) {
        return new UsageEvent(eventId, 1_700_000_000_000L, requestId, tenant, "mock-chat", "mock-a", "mock-gpt",
                prompt, completion, 50, 200, "OK", "MISS", false);
    }

    private Map<String, Object> summaryRow(String tenant) {
        List<Map<String, Object>> rows = repo.summarize(1_699_000_000_000L, 1_701_000_000_000L);
        return rows.stream()
                .filter(r -> tenant.equalsIgnoreCase(String.valueOf(r.getOrDefault("TENANT_ID", r.get("tenant_id")))))
                .findFirst()
                .orElseThrow();
    }

    private static long num(Map<String, Object> row, String upperKey) {
        Object v = row.get(upperKey);
        if (v == null) v = row.get(upperKey.toLowerCase());
        return ((Number) v).longValue();
    }

    @Test
    void fullBatchReplayDeduplicatesAndPreservesTokenSums() {
        List<UsageEvent> batch = List.of(
                event("evt-1", "req-1", "t1", 10, 20),
                event("evt-2", "req-2", "t1", 30, 40),
                event("evt-3", "req-3", "t1", 50, 60));

        UsageRepository.WriteResult first = repo.insertBatch(batch);
        assertThat(first).isEqualTo(new UsageRepository.WriteResult(3, 0));

        UsageRepository.WriteResult replay = repo.insertBatch(batch);
        assertThat(replay).isEqualTo(new UsageRepository.WriteResult(0, 3));

        assertThat(repo.count()).isEqualTo(3L);
        Map<String, Object> row = summaryRow("t1");
        assertThat(num(row, "REQUESTS")).isEqualTo(3L);
        assertThat(num(row, "PROMPT_TOKENS")).isEqualTo(90L);
        assertThat(num(row, "COMPLETION_TOKENS")).isEqualTo(120L);
    }

    @Test
    void partialDuplicateBatchInsertsOnlyNewEventsAndCountsAccurately() {
        UsageEvent e1 = event("evt-p1", "req-p1", "t-part", 10, 5);
        UsageEvent e2 = event("evt-p2", "req-p2", "t-part", 20, 10);
        UsageEvent e3 = event("evt-p3", "req-p3", "t-part", 30, 15);
        UsageEvent e4 = event("evt-p4", "req-p4", "t-part", 40, 20);

        assertThat(repo.insertBatch(List.of(e1, e2))).isEqualTo(new UsageRepository.WriteResult(2, 0));
        assertThat(repo.insertBatch(List.of(e2, e3, e4))).isEqualTo(new UsageRepository.WriteResult(2, 1));

        assertThat(repo.count()).isEqualTo(4L);
        Map<String, Object> row = summaryRow("t-part");
        assertThat(num(row, "REQUESTS")).isEqualTo(4L);
        assertThat(num(row, "PROMPT_TOKENS")).isEqualTo(100L);
        assertThat(num(row, "COMPLETION_TOKENS")).isEqualTo(50L);
    }

    @Test
    void committedBatchFollowedByCallerTimeoutDeduplicatesOnRetryAndRecordsMetrics() {
        List<UsageEvent> batch = List.of(
                event("evt-to-1", "req-to-1", "t-to", 11, 7),
                event("evt-to-2", "req-to-2", "t-to", 13, 9));

        AtomicInteger attempts = new AtomicInteger();
        UsageRepository commitThenTimeoutRepo = new UsageRepository(jdbc()) {
            @Override
            public BatchOutcome insertBatchDetailed(List<UsageEvent> events) {
                BatchOutcome outcome = super.insertBatchDetailed(events);
                if (attempts.incrementAndGet() == 1) {
                    // DB already committed attempt #1, but caller observed a socket/query timeout.
                    throw new QueryTimeoutException("simulated socket timeout after commit");
                }
                return outcome;
            }
        };

        SimpleMeterRegistry meters = new SimpleMeterRegistry();
        GatewayMetrics metrics = new GatewayMetrics(meters);
        RelayGateProperties props = new RelayGateProperties(List.of(), List.of(), List.of(),
                null, null, new UsageProps(10, Duration.ofSeconds(1), 100), null, null, null);
        UsageRecorder recorder = new UsageRecorder(props, commitThenTimeoutRepo, metrics);

        recorder.flush(batch);

        assertThat(attempts.get()).isEqualTo(2);
        assertThat(repo.count()).as("retry after commit must not double-insert").isEqualTo(2L);
        Map<String, Object> row = summaryRow("t-to");
        assertThat(num(row, "REQUESTS")).isEqualTo(2L);
        assertThat(num(row, "PROMPT_TOKENS")).isEqualTo(24L);
        assertThat(num(row, "COMPLETION_TOKENS")).isEqualTo(16L);

        assertThat(meters.find("relaygate.usage.duplicated").counter().count()).isEqualTo(2.0);
        assertThat(meters.find("relaygate.usage.failed").counter()).isNull();
    }

    @Test
    void independentRequestsReusingClientRequestIdAreRecordedSeparately() {
        UsageEvent r1 = UsageEvent.create(1_700_000_000_000L, "shared-client-rid", "t-rid", "mock-chat",
                "mock-a", "mock-gpt", 15, 25, 30, 100, "OK", "MISS", false);
        UsageEvent r2 = UsageEvent.create(1_700_000_000_100L, "shared-client-rid", "t-rid", "mock-chat",
                "mock-a", "mock-gpt", 25, 35, 40, 120, "OK", "MISS", false);

        assertThat(r1.eventId()).isNotEqualTo(r2.eventId());
        assertThat(repo.insertBatch(List.of(r1, r2))).isEqualTo(new UsageRepository.WriteResult(2, 0));

        Long byRid = jdbc().queryForObject(
                "SELECT COUNT(*) FROM usage_log WHERE request_id = ?", Long.class, "shared-client-rid");
        assertThat(byRid).isEqualTo(2L);

        Map<String, Object> row = summaryRow("t-rid");
        assertThat(num(row, "REQUESTS")).isEqualTo(2L);
        assertThat(num(row, "PROMPT_TOKENS")).isEqualTo(40L);
        assertThat(num(row, "COMPLETION_TOKENS")).isEqualTo(60L);
    }

    @Test
    void nonDuplicateDataErrorRemainsVisibleEvenWhenMixedWithDuplicate() {
        UsageEvent existing = event("evt-ok", "req-ok", "t-err", 10, 10);
        assertThat(repo.insertBatch(List.of(existing))).isEqualTo(new UsageRepository.WriteResult(1, 0));

        // Batch mixes a duplicate event_id with a NOT NULL violation (null tenant_id).
        UsageEvent invalid = event("evt-invalid", "req-bad", null, 5, 5);
        assertThatThrownBy(() -> repo.insertBatch(List.of(existing, invalid)))
                .isInstanceOf(DataIntegrityViolationException.class);

        // Recorder must count failed/dropped metrics when non-duplicate data errors persist.
        SimpleMeterRegistry meters = new SimpleMeterRegistry();
        GatewayMetrics metrics = new GatewayMetrics(meters);
        RelayGateProperties props = new RelayGateProperties(List.of(), List.of(), List.of(),
                null, null, new UsageProps(10, Duration.ofSeconds(1), 100), null, null, null);
        UsageRecorder recorder = new UsageRecorder(props, repo, metrics);
        recorder.flush(List.of(invalid));

        assertThat(meters.find("relaygate.usage.failed").counter().count()).isEqualTo(1.0);
        assertThat(meters.find("relaygate.usage.dropped").counter().count()).isEqualTo(1.0);
        assertThat(repo.count()).isEqualTo(1L);
    }

    @Test
    void mixedBatchRecordsInsertedDuplicatedAndFailedAccurately() {
        UsageEvent existing = event("evt-mix-1", "original", "t-mix", 10, 5);
        assertThat(repo.insertBatch(List.of(existing))).isEqualTo(new UsageRepository.WriteResult(1, 0));

        UsageEvent valid = event("evt-mix-2", "valid", "t-mix", 20, 15);
        UsageEvent bad = new UsageEvent("evt-mix-bad", 1_700_000_000_000L, "bad", "t-mix", "mock-chat",
                "mock-a", "mock-gpt", 99, 99, 10, 50, "Z".repeat(20), "MISS", false);

        SimpleMeterRegistry meters = new SimpleMeterRegistry();
        GatewayMetrics metrics = new GatewayMetrics(meters);
        RelayGateProperties props = new RelayGateProperties(List.of(), List.of(), List.of(),
                null, null, new UsageProps(10, Duration.ofSeconds(1), 100), null, null, null);
        UsageRecorder recorder = new UsageRecorder(props, repo, metrics);

        recorder.flush(List.of(existing, valid, bad));

        List<String> storedRequests = jdbc().queryForList("SELECT request_id FROM usage_log ORDER BY id", String.class);
        assertThat(storedRequests).containsExactly("original", "valid");
        assertThat(meters.find("relaygate.usage.written").counter().count()).isEqualTo(1.0);
        assertThat(meters.find("relaygate.usage.duplicated").counter().count()).isEqualTo(1.0);
        assertThat(meters.find("relaygate.usage.failed").counter().count()).isEqualTo(1.0);
        assertThat(meters.find("relaygate.usage.dropped").counter().count()).isEqualTo(1.0);

        Map<String, Object> row = summaryRow("t-mix");
        assertThat(num(row, "REQUESTS")).isEqualTo(2L);
        assertThat(num(row, "PROMPT_TOKENS")).isEqualTo(30L);
        assertThat(num(row, "COMPLETION_TOKENS")).isEqualTo(20L);
    }

    @Test
    void uniqueViolationOnOtherColumnIsNotMisclassifiedAsEventIdDuplicate() {
        UsageEvent first = event("evt-u1", "shared-rid", "t-u", 10, 5);
        assertThat(repo.insertBatch(List.of(first))).isEqualTo(new UsageRepository.WriteResult(1, 0));

        jdbc().execute("CREATE UNIQUE INDEX uk_extra_request_id ON usage_log (request_id)");
        UsageEvent differentEventSameRid = event("evt-u2", "shared-rid", "t-u", 10, 5);

        assertThatThrownBy(() -> repo.insertBatch(List.of(differentEventSameRid)))
                .isInstanceOf(DuplicateKeyException.class);
        assertThat(repo.count()).isEqualTo(1L);
    }

    @Test
    void perEventTransientFailurePreservesPriorResultsOnRecoveryAndPersistentFailure() {
        // Case 1: duplicate + valid + transient failure once on 'temp' -> recovers on attempt 2.
        UsageEvent existing = event("evt-tr-1", "original", "t-tr1", 10, 5);
        repo.insertBatch(List.of(existing));

        AtomicBoolean failOnce = new AtomicBoolean(true);
        JdbcTemplate recoveringJdbc = new JdbcTemplate(jdbc().getDataSource()) {
            @Override
            public int update(String sql, Object... args) {
                if (args.length == 14 && "temp".equals(args[1]) && failOnce.compareAndSet(true, false)) {
                    throw new TransientDataAccessResourceException("simulated transient failure");
                }
                return super.update(sql, args);
            }
        };
        UsageRepository recoveringRepo = new UsageRepository(recoveringJdbc);
        SimpleMeterRegistry meters1 = new SimpleMeterRegistry();
        RelayGateProperties props = new RelayGateProperties(List.of(), List.of(), List.of(),
                null, null, new UsageProps(10, Duration.ofSeconds(1), 100), null, null, null);
        UsageRecorder recorder1 = new UsageRecorder(props, recoveringRepo, new GatewayMetrics(meters1));

        UsageEvent valid1 = event("evt-tr-2", "valid", "t-tr1", 20, 10);
        UsageEvent temp1 = event("evt-tr-3", "temp", "t-tr1", 30, 15);
        recorder1.flush(List.of(existing, valid1, temp1));

        assertThat(jdbc().queryForList("SELECT request_id FROM usage_log WHERE tenant_id = 't-tr1' ORDER BY id", String.class))
                .containsExactly("original", "valid", "temp");
        assertThat(meters1.find("relaygate.usage.written").counter().count()).isEqualTo(2.0);
        assertThat(meters1.find("relaygate.usage.duplicated").counter().count()).isEqualTo(1.0);
        assertThat(meters1.find("relaygate.usage.failed").counter()).isNull();
        assertThat(meters1.find("relaygate.usage.dropped").counter()).isNull();

        // Case 2: duplicate + valid + persistent transient failure on 'temp' across all 3 attempts.
        UsageEvent existing2 = event("evt-pr-1", "original", "t-tr2", 10, 5);
        repo.insertBatch(List.of(existing2));

        JdbcTemplate persistentJdbc = new JdbcTemplate(jdbc().getDataSource()) {
            @Override
            public int update(String sql, Object... args) {
                if (args.length == 14 && "temp".equals(args[1])) {
                    throw new TransientDataAccessResourceException("simulated persistent failure");
                }
                return super.update(sql, args);
            }
        };
        UsageRepository persistentRepo = new UsageRepository(persistentJdbc);
        SimpleMeterRegistry meters2 = new SimpleMeterRegistry();
        UsageRecorder recorder2 = new UsageRecorder(props, persistentRepo, new GatewayMetrics(meters2));

        UsageEvent valid2 = event("evt-pr-2", "valid", "t-tr2", 20, 10);
        UsageEvent temp2 = event("evt-pr-3", "temp", "t-tr2", 30, 15);
        recorder2.flush(List.of(existing2, valid2, temp2));

        assertThat(jdbc().queryForList("SELECT request_id FROM usage_log WHERE tenant_id = 't-tr2' ORDER BY id", String.class))
                .containsExactly("original", "valid");
        assertThat(meters2.find("relaygate.usage.written").counter().count()).isEqualTo(1.0);
        assertThat(meters2.find("relaygate.usage.duplicated").counter().count()).isEqualTo(1.0);
        assertThat(meters2.find("relaygate.usage.failed").counter().count()).isEqualTo(1.0);
        assertThat(meters2.find("relaygate.usage.dropped").counter().count()).isEqualTo(1.0);
    }

    @Test
    void duplicateVerificationQueryFailureRetainsPriorProgressAndRetriesUnverifiedEvent() {
        UsageEvent existing = event("evt-ver-1", "original", "t-ver", 10, 5);
        repo.insertBatch(List.of(existing));

        AtomicBoolean failLookupOnce = new AtomicBoolean(true);
        JdbcTemplate flakyLookupJdbc = new JdbcTemplate(jdbc().getDataSource()) {
            @Override
            public <T> T queryForObject(String sql, Class<T> requiredType, Object... args) {
                if (sql.contains("WHERE event_id = ?") && failLookupOnce.compareAndSet(true, false)) {
                    throw new TransientDataAccessResourceException("simulated lookup error");
                }
                return super.queryForObject(sql, requiredType, args);
            }
        };
        UsageRepository flakyRepo = new UsageRepository(flakyLookupJdbc);
        SimpleMeterRegistry meters = new SimpleMeterRegistry();
        RelayGateProperties props = new RelayGateProperties(List.of(), List.of(), List.of(),
                null, null, new UsageProps(10, Duration.ofSeconds(1), 100), null, null, null);
        UsageRecorder recorder = new UsageRecorder(props, flakyRepo, new GatewayMetrics(meters));

        UsageEvent valid = event("evt-ver-2", "valid", "t-ver", 20, 10);
        recorder.flush(List.of(existing, valid));

        assertThat(jdbc().queryForList("SELECT request_id FROM usage_log WHERE tenant_id = 't-ver' ORDER BY id", String.class))
                .containsExactly("original", "valid");
        assertThat(meters.find("relaygate.usage.written").counter().count()).isEqualTo(1.0);
        assertThat(meters.find("relaygate.usage.duplicated").counter().count()).isEqualTo(1.0);
        assertThat(meters.find("relaygate.usage.failed").counter()).isNull();
    }

    @Test
    void nonDestructiveMigrationPreservesLegacyRowsAndEnablesIdempotency() {
        jdbc().execute("DROP TABLE IF EXISTS usage_log");
        for (String stmt : legacySchemaSql().split(";")) {
            String trimmed = stmt.trim();
            if (!trimmed.isEmpty()) jdbc().execute(trimmed);
        }

        // Insert two legacy rows that even share the same client request_id.
        String legacyInsert = """
                INSERT INTO usage_log (request_id, ts, tenant_id, model_alias, provider_id, upstream_model,
                                       prompt_tokens, completion_tokens, ttft_ms, latency_ms, status, cache_status, estimated)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""";
        jdbc().update(legacyInsert, "legacy-rid", 1_700_000_000_000L, "t-mig", "mock-chat", "mock-a", "mock-gpt",
                10, 5, 20, 100, "OK", "MISS", false);
        jdbc().update(legacyInsert, "legacy-rid", 1_700_000_000_500L, "t-mig", "mock-chat", "mock-a", "mock-gpt",
                20, 15, 25, 110, "OK", "MISS", false);

        // Run migrator twice to prove both non-destructive upgrade and idempotency.
        UsageSchemaMigrator.migrate(jdbc());
        UsageSchemaMigrator.migrate(jdbc());

        List<String> migratedIds = jdbc().queryForList("SELECT event_id FROM usage_log ORDER BY id", String.class);
        assertThat(migratedIds).containsExactly("legacy-1", "legacy-2");

        // New event reusing the same request_id is inserted cleanly, and replaying it is deduplicated.
        UsageEvent fresh = event("evt-post-mig", "legacy-rid", "t-mig", 30, 25);
        assertThat(repo.insertBatch(List.of(fresh))).isEqualTo(new UsageRepository.WriteResult(1, 0));
        assertThat(repo.insertBatch(List.of(fresh))).isEqualTo(new UsageRepository.WriteResult(0, 1));

        assertThat(repo.count()).isEqualTo(3L);
        Map<String, Object> row = summaryRow("t-mig");
        assertThat(num(row, "REQUESTS")).isEqualTo(3L);
        assertThat(num(row, "PROMPT_TOKENS")).isEqualTo(60L);
        assertThat(num(row, "COMPLETION_TOKENS")).isEqualTo(45L);
    }
}
