package io.github.daviffc.datasync.source.postgres;

import io.github.daviffc.datasync.core.JsonValues;
import io.github.daviffc.datasync.pipeline.definition.PostgresSourceSpec;
import io.github.daviffc.datasync.source.ReadRequest;
import io.github.daviffc.datasync.source.Source;
import io.github.daviffc.datasync.source.SourceBatch;
import io.github.daviffc.datasync.source.SourceException;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;
import java.util.regex.Pattern;

/**
 * Reads a PostgreSQL table over plain JDBC.
 * <p>
 * The query runs inside a read-only transaction with a fetch size, so the driver uses a
 * server-side cursor and keeps at most one batch in memory. Incremental reads filter with
 * {@code cursor >= watermark} and order by the cursor column, which makes it safe for the engine
 * to commit the watermark after every batch.
 */
public class PostgresSource implements Source {

    private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z_][A-Za-z0-9_]{0,62}");

    private final PostgresSourceSpec spec;
    private final UnaryOperator<String> secretLookup;

    /**
     * @param secretLookup returns the value of an environment variable or property, or {@code null}
     */
    public PostgresSource(PostgresSourceSpec spec, UnaryOperator<String> secretLookup) {
        this.spec = spec;
        this.secretLookup = secretLookup;
    }

    @Override
    public boolean orderedByCursor() {
        return true;
    }

    @Override
    public void read(ReadRequest request, Consumer<SourceBatch> consumer) {
        try (Connection connection = DriverManager.getConnection(spec.jdbcUrl(), connectionProperties())) {
            connection.setReadOnly(true);
            connection.setAutoCommit(false);
            try {
                query(connection, request, consumer);
            } finally {
                connection.rollback();
            }
        } catch (SQLException e) {
            throw new SourceException("Could not read " + qualifiedTable() + ": " + e.getMessage(), e);
        }
    }

    private void query(Connection connection, ReadRequest request, Consumer<SourceBatch> consumer) throws SQLException {
        StringBuilder sql = new StringBuilder("select * from ").append(qualifiedTable());
        boolean filtered = false;
        if (request.incremental()) {
            String cursor = request.cursorField();
            if (!IDENTIFIER.matcher(cursor).matches()) {
                throw new SourceException("Cursor field '" + cursor + "' is not a valid column name");
            }
            if (request.watermark() != null) {
                String columnType = columnType(connection, cursor);
                sql.append(" where ").append(quote(cursor)).append(" >= cast(? as ").append(columnType).append(')');
                filtered = true;
            }
            sql.append(" order by ").append(quote(cursor));
        }

        try (PreparedStatement statement = connection.prepareStatement(sql.toString(),
                ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY)) {
            statement.setFetchSize(spec.batchSize());
            if (filtered) {
                statement.setString(1, request.watermark());
            }
            try (ResultSet resultSet = statement.executeQuery()) {
                ResultSetMetaData metadata = resultSet.getMetaData();
                List<Map<String, Object>> batch = new ArrayList<>(spec.batchSize());
                while (resultSet.next()) {
                    batch.add(readRow(resultSet, metadata));
                    if (batch.size() >= spec.batchSize()) {
                        consumer.accept(new SourceBatch(batch, List.of()));
                        batch = new ArrayList<>(spec.batchSize());
                    }
                }
                if (!batch.isEmpty()) {
                    consumer.accept(new SourceBatch(batch, List.of()));
                }
            }
        }
    }

    /** Exact SQL type of the cursor column, used to cast the watermark text back to it. */
    private String columnType(Connection connection, String column) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement("""
                select format_type(a.atttypid, a.atttypmod)
                from pg_attribute a
                join pg_class c on c.oid = a.attrelid
                join pg_namespace n on n.oid = c.relnamespace
                where n.nspname = ? and c.relname = ? and a.attname = ? and a.attnum > 0 and not a.attisdropped
                """)) {
            statement.setString(1, spec.schema());
            statement.setString(2, spec.table());
            statement.setString(3, column);
            try (ResultSet resultSet = statement.executeQuery()) {
                if (!resultSet.next()) {
                    throw new SourceException("Cursor column '" + column + "' does not exist in " + qualifiedTable());
                }
                return resultSet.getString(1);
            }
        }
    }

    private static Map<String, Object> readRow(ResultSet resultSet, ResultSetMetaData metadata) throws SQLException {
        Map<String, Object> row = new LinkedHashMap<>();
        for (int i = 1; i <= metadata.getColumnCount(); i++) {
            row.put(metadata.getColumnLabel(i), readValue(resultSet, i, metadata.getColumnTypeName(i)));
        }
        return row;
    }

    private static Object readValue(ResultSet resultSet, int index, String typeName) throws SQLException {
        Object value = switch (typeName) {
            case "timestamptz" -> resultSet.getObject(index, OffsetDateTime.class);
            case "timestamp" -> resultSet.getObject(index, LocalDateTime.class);
            case "date" -> resultSet.getObject(index, LocalDate.class);
            case "json", "jsonb" -> {
                String json = resultSet.getString(index);
                yield json == null ? null : JsonValues.parse(json);
            }
            case "bool", "int8", "numeric", "float8", "text", "varchar", "bpchar" -> resultSet.getObject(index);
            case "int2", "int4" -> {
                long number = resultSet.getLong(index);
                yield resultSet.wasNull() ? null : (Object) number;
            }
            case "float4" -> {
                double number = resultSet.getDouble(index);
                yield resultSet.wasNull() ? null : (Object) number;
            }
            default -> resultSet.getString(index);
        };
        return value;
    }

    private Properties connectionProperties() {
        Properties properties = new Properties();
        properties.setProperty("user", spec.username());
        if (spec.passwordRef() != null && !spec.passwordRef().isBlank()) {
            String password = secretLookup.apply(spec.passwordRef());
            if (password == null) {
                throw new SourceException("Password reference '" + spec.passwordRef()
                        + "' is not set as an environment variable or property");
            }
            properties.setProperty("password", password);
        }
        properties.setProperty("ApplicationName", "datasync-engine");
        return properties;
    }

    private String qualifiedTable() {
        return quote(spec.schema()) + "." + quote(spec.table());
    }

    private static String quote(String identifier) {
        return '"' + identifier.replace("\"", "\"\"") + '"';
    }
}
