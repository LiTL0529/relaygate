package io.relaygate.usage;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import jakarta.annotation.PostConstruct;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Locale;

/**
 * Non-destructive, idempotent schema migrator for legacy {@code usage_log} tables created before {@code event_id}.
 * <p>
 * Steps when migrating an existing legacy table (H2 or MySQL):
 * <ol>
 *   <li>Add nullable {@code event_id VARCHAR(64)}.</li>
 *   <li>Backfill existing rows deterministically as {@code 'legacy-' + id}.</li>
 *   <li>Enforce {@code NOT NULL} and create unique index {@code uk_usage_event_id} (plus {@code idx_usage_request_id}).</li>
 * </ol>
 * Re-running on an already-migrated or fresh table is a safe no-op.
 */
@Component
public class UsageSchemaMigrator {
    private static final Logger log = LoggerFactory.getLogger(UsageSchemaMigrator.class);

    private final JdbcTemplate jdbc;

    public UsageSchemaMigrator(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @PostConstruct
    public void migrate() {
        migrate(jdbc);
    }

    public static void migrate(JdbcTemplate jdbc) {
        SchemaState state = inspect(jdbc);
        if (!state.tableExists) return;

        if (!state.hasEventIdColumn) {
            log.info("migrating legacy usage_log table: adding event_id column");
            jdbc.execute("ALTER TABLE usage_log ADD COLUMN event_id VARCHAR(64) NULL");
        }

        int backfilled = jdbc.update(
                "UPDATE usage_log SET event_id = CONCAT('legacy-', id) WHERE event_id IS NULL OR event_id = ''");
        if (backfilled > 0) {
            log.info("backfilled event_id for {} legacy usage_log rows", backfilled);
        }

        if (!state.hasEventIdColumn || state.eventIdNullable) {
            if (state.isMySql) {
                jdbc.execute("ALTER TABLE usage_log MODIFY COLUMN event_id VARCHAR(64) NOT NULL");
            } else {
                jdbc.execute("ALTER TABLE usage_log ALTER COLUMN event_id SET NOT NULL");
            }
        }

        if (!state.hasEventIdUniqueIndex) {
            log.info("creating unique index uk_usage_event_id on usage_log(event_id)");
            jdbc.execute("CREATE UNIQUE INDEX uk_usage_event_id ON usage_log (event_id)");
        }

        if (!state.hasRequestIdIndex) {
            jdbc.execute("CREATE INDEX idx_usage_request_id ON usage_log (request_id)");
        }
    }

    private record SchemaState(boolean tableExists, boolean isMySql, boolean hasEventIdColumn,
                               boolean eventIdNullable, boolean hasEventIdUniqueIndex, boolean hasRequestIdIndex) {
    }

    private static SchemaState inspect(JdbcTemplate jdbc) {
        return jdbc.execute((ConnectionCallback<SchemaState>) UsageSchemaMigrator::inspectConnection);
    }

    private static SchemaState inspectConnection(Connection conn) throws SQLException {
        DatabaseMetaData meta = conn.getMetaData();
        String product = meta.getDatabaseProductName();
        boolean isMySql = product != null && product.toLowerCase(Locale.ROOT).contains("mysql");
        String catalog = conn.getCatalog();
        String schema = isMySql ? null : conn.getSchema();

        String tableName = findTableName(meta, catalog, schema);
        if (tableName == null) {
            return new SchemaState(false, isMySql, false, false, false, false);
        }

        boolean hasEventId = false;
        boolean eventIdNullable = false;
        try (ResultSet cols = meta.getColumns(catalog, schema, tableName, null)) {
            while (cols.next()) {
                String col = cols.getString("COLUMN_NAME");
                if (col != null && col.equalsIgnoreCase("event_id")) {
                    hasEventId = true;
                    eventIdNullable = cols.getInt("NULLABLE") != DatabaseMetaData.columnNoNulls;
                }
            }
        }

        boolean hasEventIdUnique = false;
        boolean hasRequestIdIndex = false;
        try (ResultSet idxs = meta.getIndexInfo(catalog, schema, tableName, false, false)) {
            while (idxs.next()) {
                String col = idxs.getString("COLUMN_NAME");
                boolean nonUnique = idxs.getBoolean("NON_UNIQUE");
                if (col != null && col.equalsIgnoreCase("event_id") && !nonUnique) {
                    hasEventIdUnique = true;
                }
                if (col != null && col.equalsIgnoreCase("request_id")) {
                    hasRequestIdIndex = true;
                }
            }
        }

        return new SchemaState(true, isMySql, hasEventId, eventIdNullable, hasEventIdUnique, hasRequestIdIndex);
    }

    private static String findTableName(DatabaseMetaData meta, String catalog, String schema) throws SQLException {
        for (String candidate : new String[]{"usage_log", "USAGE_LOG"}) {
            try (ResultSet rs = meta.getTables(catalog, schema, candidate, new String[]{"TABLE"})) {
                if (rs.next()) return rs.getString("TABLE_NAME");
            }
        }
        return null;
    }
}
