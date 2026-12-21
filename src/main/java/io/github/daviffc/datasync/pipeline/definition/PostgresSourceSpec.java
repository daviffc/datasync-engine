package io.github.daviffc.datasync.pipeline.definition;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;

/**
 * PostgreSQL table source, read over JDBC in batches.
 *
 * @param jdbcUrl     JDBC URL of the source database
 * @param username    database user
 * @param passwordRef name of the environment variable (or Spring property) holding the password;
 *                    passwords are never stored in pipeline definitions
 * @param schema      schema of the source table
 * @param table       source table
 * @param batchSize   rows fetched per round trip and handed to the rest of the pipeline
 */
public record PostgresSourceSpec(
        @NotBlank @Pattern(regexp = "^jdbc:postgresql://.+", message = "must be a jdbc:postgresql:// URL") String jdbcUrl,
        @NotBlank String username,
        String passwordRef,
        @Pattern(regexp = Identifiers.SQL_IDENTIFIER, message = Identifiers.SQL_IDENTIFIER_MESSAGE) String schema,
        @NotBlank @Pattern(regexp = Identifiers.SQL_IDENTIFIER, message = Identifiers.SQL_IDENTIFIER_MESSAGE) String table,
        @Positive @Max(50_000) Integer batchSize) implements SourceSpec {

    public PostgresSourceSpec {
        schema = schema == null ? "public" : schema;
        batchSize = batchSize == null ? 1_000 : batchSize;
    }
}
