package io.relaygate.usage;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.condition.EnabledIf;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;

/**
 * Runs against a dedicated test MySQL instance when configured via
 * {@code -Drelaygate.test.mysql.url=...} or env {@code RELAYGATE_TEST_MYSQL_URL} (plus user/password).
 * Never touches an unspecified database by default.
 */
@EnabledIf("mysqlAvailable")
class MySqlUsageIdempotencyTest extends UsageIdempotencyTestBase {
    private static JdbcTemplate jdbc;
    private static String freshSchema;

    private static final String LEGACY_MYSQL_SCHEMA = """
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
                estimated         BOOLEAN      NOT NULL,
                INDEX idx_usage_ts_tenant (ts, tenant_id)
            ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;
            """;

    static String mysqlUrl() {
        String prop = System.getProperty("relaygate.test.mysql.url");
        if (prop != null && !prop.isBlank()) return prop;
        String env = System.getenv("RELAYGATE_TEST_MYSQL_URL");
        return env != null && !env.isBlank() ? env : null;
    }

    static String mysqlUser() {
        String prop = System.getProperty("relaygate.test.mysql.user");
        if (prop != null && !prop.isBlank()) return prop;
        String env = System.getenv("RELAYGATE_TEST_MYSQL_USER");
        return env != null && !env.isBlank() ? env : "relaygate";
    }

    static String mysqlPassword() {
        String prop = System.getProperty("relaygate.test.mysql.password");
        if (prop != null && !prop.isBlank()) return prop;
        String env = System.getenv("RELAYGATE_TEST_MYSQL_PASSWORD");
        return env != null && !env.isBlank() ? env : "relaygate";
    }

    static boolean mysqlAvailable() {
        String url = mysqlUrl();
        if (url == null) return false;
        try (Connection c = DriverManager.getConnection(url, mysqlUser(), mysqlPassword())) {
            return c.isValid(2);
        } catch (Exception e) {
            return false;
        }
    }

    @BeforeAll
    static void setUpMySql() throws Exception {
        DriverManagerDataSource ds = new DriverManagerDataSource(mysqlUrl(), mysqlUser(), mysqlPassword());
        jdbc = new JdbcTemplate(ds);
        freshSchema = new ClassPathResource("schema-mysql.sql").getContentAsString(StandardCharsets.UTF_8);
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
        return LEGACY_MYSQL_SCHEMA;
    }
}
