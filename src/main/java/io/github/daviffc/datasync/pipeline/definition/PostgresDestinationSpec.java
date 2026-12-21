package io.github.daviffc.datasync.pipeline.definition;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;

import java.util.List;

/**
 * Table in the engine's own PostgreSQL database. Keeping the destination next to the engine's
 * state is what allows data and watermark to be committed in a single transaction.
 *
 * @param schema     destination schema
 * @param table      destination table, created on the first run
 * @param primaryKey fields that identify a record; used for upserts
 * @param batchSize  rows per upsert batch
 */
public record PostgresDestinationSpec(
        @Pattern(regexp = Identifiers.SQL_IDENTIFIER, message = Identifiers.SQL_IDENTIFIER_MESSAGE) String schema,
        @NotBlank @Pattern(regexp = Identifiers.SQL_IDENTIFIER, message = Identifiers.SQL_IDENTIFIER_MESSAGE) String table,
        @NotEmpty List<@NotBlank String> primaryKey,
        @Positive @Max(10_000) Integer batchSize) implements DestinationSpec {

    public PostgresDestinationSpec {
        schema = schema == null ? "public" : schema;
        primaryKey = primaryKey == null ? List.of() : List.copyOf(primaryKey);
        batchSize = batchSize == null ? 500 : batchSize;
    }
}
