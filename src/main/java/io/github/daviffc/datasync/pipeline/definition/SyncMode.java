package io.github.daviffc.datasync.pipeline.definition;

public enum SyncMode {
    /** Every run reads the whole source and upserts it. */
    FULL,
    /** Each run reads only records whose cursor field is at or after the stored watermark. */
    INCREMENTAL
}
