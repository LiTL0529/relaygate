package io.relaygate.usage;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.DependsOn;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Persists usage events idempotently via the unique constraint on {@code event_id}.
 * <p>
 * Uses a fast transactional JDBC batch for the normal (clean) path. When the database raises a
 * {@link DataIntegrityViolationException} (including {@link DuplicateKeyException}), the batch rolls back and
 * falls back to per-event inserts so valid rows commit cleanly, genuine {@code event_id} duplicates are verified
 * and counted separately (preventing unique violations on other columns from being misclassified as duplicates),
 * and non-duplicate failures are returned per event without losing counts of already-committed rows.
 */
@Repository
@DependsOn("usageSchemaMigrator")
public class UsageRepository {
    private static final String INSERT = """
            INSERT INTO usage_log (event_id, request_id, ts, tenant_id, model_alias, provider_id, upstream_model,
                                   prompt_tokens, completion_tokens, ttft_ms, latency_ms, status, cache_status, estimated)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""";

    public record WriteResult(int inserted, int duplicates) {
    }

    public record FailedEvent(UsageEvent event, RuntimeException error) {
    }

    public record BatchOutcome(int inserted, int duplicates, List<FailedEvent> failed) {
        public WriteResult toWriteResult() {
            return new WriteResult(inserted, duplicates);
        }
    }

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;

    @Autowired
    public UsageRepository(JdbcTemplate jdbc, PlatformTransactionManager txManager) {
        this.jdbc = jdbc;
        this.tx = new TransactionTemplate(txManager);
    }

    public UsageRepository(JdbcTemplate jdbc) {
        this(jdbc, new DataSourceTransactionManager(Objects.requireNonNull(jdbc.getDataSource())));
    }

    /**
     * Inserts a batch of events idempotently by {@code event_id}, throwing on any non-duplicate event failure.
     */
    public WriteResult insertBatch(List<UsageEvent> events) {
        BatchOutcome outcome = insertBatchDetailed(events);
        if (!outcome.failed().isEmpty()) {
            throw outcome.failed().get(0).error();
        }
        return outcome.toWriteResult();
    }

    /**
     * Inserts a batch of events and reports per-event outcomes (newly inserted, verified {@code event_id}
     * duplicates, and failed events). For multi-row batches, uses a fast transactional JDBC batch and falls back
     * to per-event inserts on integrity errors; inside the per-event fallback any runtime error (including
     * transient DB errors or duplicate-verification query failures) is recorded on that event so already-confirmed
     * inserts/duplicates are never lost or miscounted.
     */
    public BatchOutcome insertBatchDetailed(List<UsageEvent> events) {
        if (events.isEmpty()) return new BatchOutcome(0, 0, List.of());
        if (events.size() == 1) return insertIndividually(events);
        try {
            tx.executeWithoutResult(status -> jdbc.batchUpdate(INSERT, events, events.size(), (ps, e) -> {
                ps.setString(1, e.eventId());
                ps.setString(2, e.requestId());
                ps.setLong(3, e.timestamp());
                ps.setString(4, e.tenantId());
                ps.setString(5, e.modelAlias());
                ps.setString(6, e.providerId());
                ps.setString(7, e.upstreamModel());
                ps.setLong(8, e.promptTokens());
                ps.setLong(9, e.completionTokens());
                ps.setLong(10, e.ttftMillis());
                ps.setLong(11, e.latencyMillis());
                ps.setString(12, e.status());
                ps.setString(13, e.cacheStatus());
                ps.setBoolean(14, e.estimated());
            }));
            return new BatchOutcome(events.size(), 0, List.of());
        } catch (DataIntegrityViolationException integrityError) {
            return insertIndividually(events);
        }
    }

    private BatchOutcome insertIndividually(List<UsageEvent> events) {
        int inserted = 0;
        int duplicates = 0;
        List<FailedEvent> failed = new ArrayList<>();
        for (UsageEvent e : events) {
            try {
                jdbc.update(INSERT,
                        e.eventId(), e.requestId(), e.timestamp(), e.tenantId(), e.modelAlias(),
                        e.providerId(), e.upstreamModel(), e.promptTokens(), e.completionTokens(),
                        e.ttftMillis(), e.latencyMillis(), e.status(), e.cacheStatus(), e.estimated());
                inserted++;
            } catch (DuplicateKeyException dup) {
                // Verify the conflict is truly on event_id (not on an extra custom unique constraint).
                // If the verification query itself fails transiently, keep the event in failed for retry.
                try {
                    if (eventExists(e.eventId())) {
                        duplicates++;
                    } else {
                        failed.add(new FailedEvent(e, dup));
                    }
                } catch (RuntimeException verifyErr) {
                    failed.add(new FailedEvent(e, verifyErr));
                }
            } catch (RuntimeException ex) {
                failed.add(new FailedEvent(e, ex));
            }
        }
        return new BatchOutcome(inserted, duplicates, failed);
    }

    private boolean eventExists(String eventId) {
        if (eventId == null) return false;
        Integer count = jdbc.queryForObject(
                "SELECT COUNT(*) FROM usage_log WHERE event_id = ?", Integer.class, eventId);
        return count != null && count > 0;
    }

    /** Per tenant and model totals in a time range: the basis for chargeback / reconciliation. */
    public List<Map<String, Object>> summarize(long fromMillis, long toMillis) {
        return jdbc.queryForList("""
                SELECT tenant_id, model_alias,
                       COUNT(*)                                        AS requests,
                       SUM(prompt_tokens)                              AS prompt_tokens,
                       SUM(completion_tokens)                          AS completion_tokens,
                       SUM(CASE WHEN status = 'OK' THEN 0 ELSE 1 END)  AS failed,
                       SUM(CASE WHEN cache_status IN ('HIT','SEMANTIC_HIT') THEN 1 ELSE 0 END) AS cache_hits,
                       SUM(CASE WHEN estimated THEN 1 ELSE 0 END)      AS estimated
                FROM usage_log
                WHERE ts >= ? AND ts < ?
                GROUP BY tenant_id, model_alias
                ORDER BY tenant_id, model_alias""", fromMillis, toMillis);
    }

    public long count() {
        Long n = jdbc.queryForObject("SELECT COUNT(*) FROM usage_log", Long.class);
        return n == null ? 0 : n;
    }
}
