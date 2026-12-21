package io.github.daviffc.datasync.run;

import java.time.Instant;

/**
 * One execution of a pipeline and its outcome.
 */
public record Run(
        long id,
        String pipelineName,
        RunTrigger trigger,
        RunStatus status,
        Instant startedAt,
        Instant finishedAt,
        Long durationMs,
        long rowsRead,
        long rowsLoaded,
        long rowsRejected,
        long rowsFiltered,
        long rowsSkipped,
        String watermark,
        String error) {
}
