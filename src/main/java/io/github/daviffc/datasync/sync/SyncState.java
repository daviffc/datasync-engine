package io.github.daviffc.datasync.sync;

import java.time.Instant;

/**
 * Progress of an incremental pipeline: the highest cursor value already loaded.
 */
public record SyncState(String pipelineName, String cursorField, String watermark, Instant updatedAt) {
}
