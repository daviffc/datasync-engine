package io.github.daviffc.datasync.pipeline.definition;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;

/**
 * Where a pipeline reads from. The {@code type} property selects the connector.
 */
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, include = JsonTypeInfo.As.PROPERTY, property = "type")
@JsonSubTypes({
        @JsonSubTypes.Type(value = RestSourceSpec.class, name = "rest"),
        @JsonSubTypes.Type(value = CsvSourceSpec.class, name = "csv"),
        @JsonSubTypes.Type(value = PostgresSourceSpec.class, name = "postgres")
})
public sealed interface SourceSpec permits RestSourceSpec, CsvSourceSpec, PostgresSourceSpec {
}
