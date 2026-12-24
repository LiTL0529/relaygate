package io.relaygate.usage;

import org.junit.jupiter.api.BeforeAll;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

class H2UsageIdempotencyTest extends UsageIdempotencyTestBase {
    private static JdbcTemplate jdbc;
    private static String freshSchema;

    private static final String LEGACY_H2_SCHEMA = """
            CREATE TABLE usage_log (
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
            CREATE INDEX idx_usage_ts_tenant ON usage_log (ts, tenant_id);
            """;

    @BeforeAll
    static void setUpH2() throws Exception {
        String dbName = "usage_idemp_" + UUID.randomUUID().toString().replace("-", "");
        DriverManagerDataSource ds = new DriverManagerDataSource(
                "jdbc:h2:mem:" + dbName + ";MODE=MySQL;DB_CLOSE_DELAY=-1", "sa", "");
        jdbc = new JdbcTemplate(ds);
        freshSchema = new ClassPathResource("schema-h2.sql").getContentAsString(StandardCharsets.UTF_8);
    }

    @Override
    protected JdbcTemplate jdbc() {
        return jdbc;
    }

    @Override
    protected String freshSchemaSql() {
        return freshSchema;
    }

    @Override
    protected String legacySchemaSql() {
        return LEGACY_H2_SCHEMA;
    }
}
