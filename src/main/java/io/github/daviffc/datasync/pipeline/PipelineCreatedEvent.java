package io.github.daviffc.datasync.pipeline;

/**
 * Published after a pipeline is stored, so the scheduler can pick up its cron expression.
 */
public record PipelineCreatedEvent(Pipeline pipeline) {
}
