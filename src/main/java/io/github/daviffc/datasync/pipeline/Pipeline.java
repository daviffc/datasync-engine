package io.github.daviffc.datasync.pipeline;

import io.github.daviffc.datasync.pipeline.definition.PipelineDefinition;

import java.time.Instant;

/**
 * A stored pipeline: its validated definition plus bookkeeping columns.
 */
public record Pipeline(long id, String name, PipelineDefinition definition, Instant createdAt, Instant updatedAt) {
}
