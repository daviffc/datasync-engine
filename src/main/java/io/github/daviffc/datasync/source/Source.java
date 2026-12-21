package io.github.daviffc.datasync.source;

import java.util.function.Consumer;

/**
 * A connector that reads records from an external system and hands them over in batches.
 * Implementations stream: they must not hold the whole dataset in memory.
 */
public interface Source {

    /**
     * Reads every record that matches the request and passes them to {@code consumer} batch by batch.
     * A failure inside the consumer stops the read and propagates to the caller.
     *
     * @throws SourceException when the external system cannot be read
     */
    void read(ReadRequest request, Consumer<SourceBatch> consumer);

    /**
     * Whether batches arrive in ascending cursor order. Only then is it safe to commit the
     * watermark after every batch; otherwise the engine commits it once, at the end of the run.
     */
    default boolean orderedByCursor() {
        return false;
    }
}
