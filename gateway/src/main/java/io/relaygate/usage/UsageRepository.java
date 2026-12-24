package io.relaygate.usage;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Map;

@Repository
public class UsageRepository {
    private static final String INSERT = """
            INSERT INTO usage_log (request_id, ts, tenant_id, model_alias, provider_id, upstream_model,
                                   prompt_tokens, completion_tokens, ttft_ms, latency_ms, status, cache_status, estimated)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""";

    private final JdbcTemplate jdbc;

    public UsageRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public void insertBatch(List<UsageEvent> events) {
        jdbc.batchUpdate(INSERT, events, events.size(), (ps, e) -> {
            ps.setString(1, e.requestId());
            ps.setLong(2, e.timestamp());
            ps.setString(3, e.tenantId());
            ps.setString(4, e.modelAlias());
            ps.setString(5, e.providerId());
            ps.setString(6, e.upstreamModel());
            ps.setLong(7, e.promptTokens());
            ps.setLong(8, e.completionTokens());
            ps.setLong(9, e.ttftMillis());
            ps.setLong(10, e.latencyMillis());
            ps.setString(11, e.status());
            ps.setString(12, e.cacheStatus());
            ps.setBoolean(13, e.estimated());
        });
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
                       SUM(CASE WHEN cache_status = 'COALESCED' THEN 1 ELSE 0 END) AS coalesced,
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
