package io.relaygate.usage;

import io.relaygate.RelayGateApplication;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end Spring Boot startup verification for upgrading an existing file-based legacy H2 database
 * (created with pre-event_id schema) across two consecutive application boots.
 */
class LegacyH2UpgradeBootTest {

    private static final String LEGACY_H2_SCHEMA = """
            CREATE TABLE IF NOT EXISTS usage_log (
                id                BIGINT AUTO_INCREMENT PRIMARY KEY,
                request_id        VARCHAR(64)  NOT NULL,
                ts                BIGINT       NOT NULL,
                tenant_id         VARCHAR(64)  NOT NULL,
                model_alias       VARCHAR(128) NOT NULL,
                provider_id       VARCHAR(64),
                upstream_model    VARCHAR(128),
                prompt_tokens     BIGINT       NOT NULL,
                completion_tokens BIGINT       NOT NULL,
                ttft_ms           BIGINT,
                latency_ms        BIGINT,
                status            VARCHAR(16)  NOT NULL,
                cache_status      VARCHAR(16),
                estimated         BOOLEAN      NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_usage_ts_tenant ON usage_log (ts, tenant_id);
            """;

    @Test
    void upgradesLegacyFileH2OnFirstBootAndRemainsHealthyOnSecondBoot(@TempDir Path tempDir) {
        String dbFile = tempDir.resolve("legacy-usage").toAbsolutePath().toString().replace('\\', '/');
        String jdbcUrl = "jdbc:h2:file:" + dbFile + ";MODE=MySQL";

        // Seed a pre-event_id legacy H2 database with two historical rows.
        JdbcTemplate seedJdbc = new JdbcTemplate(new DriverManagerDataSource(jdbcUrl, "sa", ""));
        for (String stmt : LEGACY_H2_SCHEMA.split(";")) {
            if (!stmt.isBlank()) seedJdbc.execute(stmt.trim());
        }
        String legacyInsert = """
                INSERT INTO usage_log (request_id, ts, tenant_id, model_alias, provider_id, upstream_model,
                                       prompt_tokens, completion_tokens, ttft_ms, latency_ms, status, cache_status, estimated)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""";
        seedJdbc.update(legacyInsert, "legacy-req-1", 1_700_000_000_000L, "demo", "mock-chat", "mock-a", "mock-gpt",
                10, 5, 20, 100, "OK", "MISS", false);
        seedJdbc.update(legacyInsert, "legacy-req-1", 1_700_000_000_100L, "demo", "mock-chat", "mock-a", "mock-gpt",
                20, 15, 25, 110, "OK", "MISS", false);

        // First real Spring Boot boot with default spring.sql.init.mode=always and schema-h2.sql.
        UsageEvent newEvent = new UsageEvent("evt-boot-1", 1_700_000_000_200L, "legacy-req-1", "demo", "mock-chat",
                "mock-a", "mock-gpt", 30, 25, 15, 90, "OK", "MISS", false);
        try (ConfigurableApplicationContext ctx1 = boot(jdbcUrl)) {
            JdbcTemplate jdbc1 = ctx1.getBean(JdbcTemplate.class);
            UsageRepository repo1 = ctx1.getBean(UsageRepository.class);

            List<String> migrated = jdbc1.queryForList("SELECT event_id FROM usage_log ORDER BY id", String.class);
            assertThat(migrated).containsExactly("legacy-1", "legacy-2");

            assertThat(repo1.insertBatch(List.of(newEvent))).isEqualTo(new UsageRepository.WriteResult(1, 0));
            assertThat(repo1.insertBatch(List.of(newEvent))).isEqualTo(new UsageRepository.WriteResult(0, 1));
            assertThat(repo1.count()).isEqualTo(3L);
        }

        // Second consecutive boot against the already-upgraded file H2 database must succeed cleanly.
        try (ConfigurableApplicationContext ctx2 = boot(jdbcUrl)) {
            UsageRepository repo2 = ctx2.getBean(UsageRepository.class);
            assertThat(repo2.count()).isEqualTo(3L);
            assertThat(repo2.insertBatch(List.of(newEvent))).isEqualTo(new UsageRepository.WriteResult(0, 1));

            List<Map<String, Object>> rows = repo2.summarize(1_699_000_000_000L, 1_701_000_000_000L);
            assertThat(rows).hasSize(1);
            assertThat(((Number) rows.get(0).get("REQUESTS")).longValue()).isEqualTo(3L);
            assertThat(((Number) rows.get(0).get("PROMPT_TOKENS")).longValue()).isEqualTo(60L);
            assertThat(((Number) rows.get(0).get("COMPLETION_TOKENS")).longValue()).isEqualTo(45L);
        }
    }

    private static ConfigurableApplicationContext boot(String jdbcUrl) {
        return new SpringApplicationBuilder(RelayGateApplication.class)
                .run(
                        "--server.port=0",
                        "--server.address=127.0.0.1",
                        "--spring.datasource.url=" + jdbcUrl,
                        "--spring.sql.init.mode=always",
                        "--spring.sql.init.platform=h2");
    }
}
