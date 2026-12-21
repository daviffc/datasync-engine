package io.github.daviffc.datasync.core;

/**
 * Logical column types understood by the engine. Sources produce values that map to one of these
 * types, the {@code cast} transform converts between them and the PostgreSQL destination maps each
 * one to a column type.
 */
public enum FieldType {
    BOOLEAN,
    LONG,
    DECIMAL,
    DOUBLE,
    TEXT,
    DATE,
    TIMESTAMP,
    JSON
}
