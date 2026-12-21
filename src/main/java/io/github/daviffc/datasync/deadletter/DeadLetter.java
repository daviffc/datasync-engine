package io.github.daviffc.datasync.deadletter;

import java.time.Instant;

/**
 * A stored rejected record.
 *
 * @param payload JSON text of the record as it was when rejected
 */
public record DeadLetter(long id, String pipelineName, Long runId, String stage, String reason, String payload,
                         Instant createdAt) {
}
