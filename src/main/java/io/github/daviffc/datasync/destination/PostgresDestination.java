package io.github.daviffc.datasync.destination;

import io.github.daviffc.datasync.core.FieldType;
import io.github.daviffc.datasync.core.JsonValues;
import io.github.daviffc.datasync.core.RejectedRecord;
import io.github.daviffc.datasync.core.ValueConversionException;
import io.github.daviffc.datasync.core.Values;
import io.github.daviffc.datasync.pipeline.definition.PostgresDestinationSpec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.datasource.DataSourceUtils;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Loads records into a table of the engine's own PostgreSQL database.
 * <ul>
 *   <li>creates the schema and table on first use, with column types inferred from the records,
 *       a primary key and a {@code _synced_at} column;</li>
 *   <li>adds columns for fields it has not seen before ({@code ALTER TABLE ... ADD COLUMN});</li>
 *   <li>upserts with {@code INSERT ... ON CONFLICT (pk) DO UPDATE} in JDBC batches;</li>
 *   <li>rejects individual rows (null key, value that does not fit its column, constraint
 *       violation) without failing the batch: a failed JDBC batch is rolled back to a savepoint
 *       and retried row by row to isolate the bad rows.</li>
 * </ul>
 * Rows must be loaded inside a transaction owned by the caller, so they commit together with the
 * pipeline's watermark. Table creation and new columns are committed separately (see {@link #ensureTable}).
 */
@Component
public class PostgresDestination {

    private static final Logger log = LoggerFactory.getLogger(PostgresDestination.class);

    private static final int MAX_DDL_ATTEMPTS = 5;

    private final DataSource dataSource;

    public PostgresDestination(DataSource dataSource) {
        this.dataSource = dataSource;
    }

    public LoadResult load(PostgresDestinationSpec spec, List<Map<String, Object>> records) {
        if (!TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException("PostgresDestination.load must run inside a transaction");
        }
        if (records.isEmpty()) {
            return new LoadResult(0, List.of());
        }
        Connection connection = DataSourceUtils.getConnection(dataSource);
        try {
            return load(connection, spec, records);
        } catch (SQLException e) {
            throw new DestinationException("Could not load into " + spec.schema() + "." + spec.table() + ": " + e.getMessage(), e);
        } finally {
            DataSourceUtils.releaseConnection(connection, dataSource);
        }
    }

    private LoadResult load(Connection connection, PostgresDestinationSpec spec, List<Map<String, Object>> records)
            throws SQLException {
        List<String> primaryKey = spec.primaryKey().stream().map(ColumnNames::normalize).toList();
        List<RejectedRecord> rejected = new ArrayList<>();

        List<Row> rows = new ArrayList<>(records.size());
        for (Map<String, Object> record : records) {
            Map<String, Object> normalized = normalize(record);
            String missingKey = primaryKey.stream().filter(column -> normalized.get(column) == null).findFirst().orElse(null);
            if (missingKey != null) {
                rejected.add(reject(record, "primary key column '" + missingKey + "' is null or missing"));
            } else {
                rows.add(new Row(record, normalized));
            }
        }
        if (rows.isEmpty()) {
            return new LoadResult(0, rejected);
        }

        Map<String, FieldType> columns = ensureTable(spec, primaryKey, inferTypes(rows));

        Map<List<String>, Row> byKey = new LinkedHashMap<>();
        for (Row row : rows) {
            try {
                Row coerced = row.coerce(columns);
                byKey.put(coerced.key(primaryKey), coerced);
            } catch (ValueConversionException e) {
                rejected.add(reject(row.original(), e.getMessage()));
            }
        }

        List<Row> unique = new ArrayList<>(byKey.values());
        Set<String> batchColumns = new LinkedHashSet<>(primaryKey);
        unique.forEach(row -> batchColumns.addAll(row.values().keySet()));
        String sql = upsertSql(spec, primaryKey, new ArrayList<>(batchColumns));

        int loaded = 0;
        for (int from = 0; from < unique.size(); from += spec.batchSize()) {
            List<Row> chunk = unique.subList(from, Math.min(from + spec.batchSize(), unique.size()));
            loaded += executeWithFallback(connection, sql, new ArrayList<>(batchColumns), columns, chunk, rejected);
        }
        return new LoadResult(loaded, rejected);
    }

    private int executeWithFallback(Connection connection, String sql, List<String> batchColumns, Map<String, FieldType> types,
                                    List<Row> chunk, List<RejectedRecord> rejected) throws SQLException {
        Savepoint savepoint = connection.setSavepoint();
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            for (Row row : chunk) {
                bind(statement, batchColumns, types, row);
                statement.addBatch();
            }
            statement.executeBatch();
            connection.releaseSavepoint(savepoint);
            return chunk.size();
        } catch (SQLException batchFailure) {
            connection.rollback(savepoint);
            log.debug("Batch upsert failed ({}); retrying {} rows one by one", batchFailure.getMessage(), chunk.size());
        }

        int loaded = 0;
        for (Row row : chunk) {
            Savepoint rowSavepoint = connection.setSavepoint();
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                bind(statement, batchColumns, types, row);
                statement.executeUpdate();
                connection.releaseSavepoint(rowSavepoint);
                loaded++;
            } catch (SQLException rowFailure) {
                connection.rollback(rowSavepoint);
                if (!isRowLevel(rowFailure)) {
                    throw rowFailure;
                }
                rejected.add(reject(row.original(), firstLine(rowFailure.getMessage())));
            }
        }
        return loaded;
    }

    /**
     * Creates the table or adds missing columns, then returns the logical type of every column.
     * <p>
     * DDL runs on its own autocommit connection, outside the batch transaction. In PostgreSQL,
     * {@code IF NOT EXISTS} is not safe against concurrent sessions: two pipelines creating the same
     * schema at the same moment make one of them fail on the catalog's unique index. Every DDL
     * statement here is idempotent and additive, so a session that loses the race reads the catalog
     * again (a new transaction, so it sees the winner's commit) and carries on. Committing the DDL
     * independently is safe for the same reason: an empty table or an extra nullable column left
     * behind by a failed batch changes nothing for readers.
     */
    private Map<String, FieldType> ensureTable(PostgresDestinationSpec spec, List<String> primaryKey,
                                               Map<String, FieldType> inferred) throws SQLException {
        try (Connection ddl = dataSource.getConnection()) {
            ddl.setAutoCommit(true);
            for (int attempt = 1; ; attempt++) {
                try {
                    return ensureTableOnce(ddl, spec, primaryKey, inferred);
                } catch (SQLException e) {
                    if (!isConcurrentDdl(e) || attempt >= MAX_DDL_ATTEMPTS) {
                        throw e;
                    }
                    log.debug("Concurrent DDL on {}.{} ({}); re-reading the catalog", spec.schema(), spec.table(), e.getSQLState());
                }
            }
        }
    }

    private Map<String, FieldType> ensureTableOnce(Connection ddl, PostgresDestinationSpec spec, List<String> primaryKey,
                                                   Map<String, FieldType> inferred) throws SQLException {
        Map<String, FieldType> existing = existingColumns(ddl, spec);
        if (!existing.isEmpty() && existing.keySet().containsAll(inferred.keySet())) {
            return existing;
        }
        String table = qualified(spec);
        try (Statement statement = ddl.createStatement()) {
            if (existing.isEmpty()) {
                statement.execute("create schema if not exists " + ColumnNames.quote(spec.schema()));
                String columns = inferred.entrySet().stream()
                        .map(e -> ColumnNames.quote(e.getKey()) + " " + TableSchema.sqlType(e.getValue()))
                        .collect(Collectors.joining(", "));
                String key = primaryKey.stream().map(ColumnNames::quote).collect(Collectors.joining(", "));
                statement.execute("create table if not exists " + table + " (" + columns + ", "
                        + ColumnNames.quote(TableSchema.SYNCED_AT) + " timestamptz not null default now(), primary key (" + key + "))");
                log.info("Created table {} with columns {}", table, inferred);
                existing = existingColumns(ddl, spec);
            }
            for (Map.Entry<String, FieldType> column : inferred.entrySet()) {
                if (!existing.containsKey(column.getKey())) {
                    statement.execute("alter table " + table + " add column if not exists "
                            + ColumnNames.quote(column.getKey()) + " " + TableSchema.sqlType(column.getValue()));
                    log.info("Schema evolution: added column {} {} to {}", column.getKey(), column.getValue(), table);
                }
            }
        }
        return existingColumns(ddl, spec);
    }

    /** Errors raised when another session created the same schema, table or column first. */
    private static boolean isConcurrentDdl(SQLException e) {
        String state = e.getSQLState();
        return "23505".equals(state) || "42P06".equals(state) || "42P07".equals(state) || "42701".equals(state);
    }

    private static Map<String, FieldType> existingColumns(Connection connection, PostgresDestinationSpec spec) throws SQLException {
        Map<String, FieldType> columns = new LinkedHashMap<>();
        try (PreparedStatement statement = connection.prepareStatement("""
                select column_name, data_type
                from information_schema.columns
                where table_schema = ? and table_name = ?
                order by ordinal_position
                """)) {
            statement.setString(1, spec.schema());
            statement.setString(2, spec.table());
            try (ResultSet resultSet = statement.executeQuery()) {
                while (resultSet.next()) {
                    columns.put(resultSet.getString(1), TableSchema.fieldType(resultSet.getString(2)));
                }
            }
        }
        return columns;
    }

    /** Column types for this batch: the widest type seen per column, {@code TEXT} when only nulls were seen. */
    private static Map<String, FieldType> inferTypes(List<Row> rows) {
        Map<String, FieldType> types = new LinkedHashMap<>();
        for (Row row : rows) {
            for (Map.Entry<String, Object> entry : row.values().entrySet()) {
                FieldType type = Values.typeOf(entry.getValue());
                types.put(entry.getKey(), type == null ? types.get(entry.getKey()) : Values.widen(types.get(entry.getKey()), type));
            }
        }
        types.replaceAll((column, type) -> type == null ? FieldType.TEXT : type);
        return types;
    }

    private static String upsertSql(PostgresDestinationSpec spec, List<String> primaryKey, List<String> columns) {
        String names = columns.stream().map(ColumnNames::quote).collect(Collectors.joining(", "));
        String placeholders = columns.stream().map(c -> "?").collect(Collectors.joining(", "));
        String key = primaryKey.stream().map(ColumnNames::quote).collect(Collectors.joining(", "));
        List<String> updates = new ArrayList<>();
        for (String column : columns) {
            if (!primaryKey.contains(column)) {
                updates.add(ColumnNames.quote(column) + " = excluded." + ColumnNames.quote(column));
            }
        }
        String syncedAt = ColumnNames.quote(TableSchema.SYNCED_AT);
        updates.add(syncedAt + " = excluded." + syncedAt);
        return "insert into " + qualified(spec) + " (" + names + ", " + syncedAt + ") values (" + placeholders + ", now())"
                + " on conflict (" + key + ") do update set " + String.join(", ", updates);
    }

    private static void bind(PreparedStatement statement, List<String> columns, Map<String, FieldType> types, Row row)
            throws SQLException {
        for (int i = 0; i < columns.size(); i++) {
            Object value = row.values().get(columns.get(i));
            int index = i + 1;
            if (value == null) {
                statement.setNull(index, Types.NULL);
                continue;
            }
            switch (types.getOrDefault(columns.get(i), FieldType.TEXT)) {
                case JSON -> statement.setObject(index, JsonValues.write(value), Types.OTHER);
                case TEXT -> statement.setObject(index, Values.toText(value), Types.OTHER);
                default -> statement.setObject(index, value);
            }
        }
    }

    private static Map<String, Object> normalize(Map<String, Object> record) {
        Map<String, Object> normalized = new LinkedHashMap<>();
        record.forEach((field, value) -> normalized.put(ColumnNames.normalize(field), value));
        return normalized;
    }

    private static RejectedRecord reject(Map<String, Object> record, String reason) {
        return new RejectedRecord(RejectedRecord.Stage.LOAD, reason, record);
    }

    private static String qualified(PostgresDestinationSpec spec) {
        return ColumnNames.quote(spec.schema()) + "." + ColumnNames.quote(spec.table());
    }

    /**
     * Data exceptions (SQLSTATE class 22) and integrity violations (class 23) concern a single row.
     * Anything else (missing table, missing unique constraint, permissions) would fail every row,
     * so it fails the load instead of silently dead-lettering the whole batch.
     */
    private static boolean isRowLevel(SQLException e) {
        String state = e.getSQLState();
        return state != null && (state.startsWith("22") || state.startsWith("23"));
    }

    private static String firstLine(String message) {
        if (message == null) {
            return "rejected by the database";
        }
        int newline = message.indexOf('\n');
        return newline < 0 ? message : message.substring(0, newline);
    }

    /**
     * @param original the record as received, kept for the dead-letter payload
     * @param values   normalized column name to value
     */
    private record Row(Map<String, Object> original, Map<String, Object> values) {

        Row coerce(Map<String, FieldType> columns) {
            Map<String, Object> coerced = new LinkedHashMap<>();
            values.forEach((column, value) -> {
                try {
                    coerced.put(column, Values.convert(value, columns.getOrDefault(column, FieldType.TEXT)));
                } catch (ValueConversionException e) {
                    throw new ValueConversionException("column '" + column + "': " + e.getMessage());
                }
            });
            return new Row(original, coerced);
        }

        List<String> key(List<String> primaryKey) {
            return primaryKey.stream().map(values::get).map(Values::toText).toList();
        }
    }
}
