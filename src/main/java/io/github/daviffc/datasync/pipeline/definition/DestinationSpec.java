package io.github.daviffc.datasync.pipeline.definition;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;

/**
 * Where a pipeline writes to. The {@code type} property selects the destination.
 */
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, include = JsonTypeInfo.As.PROPERTY, property = "type")
@JsonSubTypes({
        @JsonSubTypes.Type(value = PostgresDestinationSpec.class, name = "postgres")
})
public sealed interface DestinationSpec permits PostgresDestinationSpec {
}
