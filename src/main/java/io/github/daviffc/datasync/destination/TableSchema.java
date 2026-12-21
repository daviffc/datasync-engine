package io.github.daviffc.datasync.destination;

import io.github.daviffc.datasync.core.FieldType;

import java.util.Locale;

/**
 * Mapping between the engine's logical types and PostgreSQL column types.
 */
final class TableSchema {

    static final String SYNCED_AT = "_synced_at";

    private TableSchema() {
    }

    static String sqlType(FieldType type) {
        return switch (type) {
            case BOOLEAN -> "boolean";
            case LONG -> "bigint";
            case DECIMAL -> "numeric";
            case DOUBLE -> "double precision";
            case TEXT -> "text";
            case DATE -> "date";
            case TIMESTAMP -> "timestamptz";
            case JSON -> "jsonb";
        };
    }

    /** Logical type of an existing column, from {@code information_schema.columns.data_type}. */
    static FieldType fieldType(String dataType) {
        return switch (dataType.toLowerCase(Locale.ROOT)) {
            case "boolean" -> FieldType.BOOLEAN;
            case "bigint", "integer", "smallint" -> FieldType.LONG;
            case "numeric", "decimal" -> FieldType.DECIMAL;
            case "double precision", "real" -> FieldType.DOUBLE;
            case "date" -> FieldType.DATE;
            case "timestamp with time zone", "timestamp without time zone" -> FieldType.TIMESTAMP;
            case "json", "jsonb" -> FieldType.JSON;
            default -> FieldType.TEXT;
        };
    }
}
