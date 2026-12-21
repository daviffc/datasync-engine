package io.github.daviffc.datasync.sync;

/**
 * Totals of one synchronization.
 *
 * @param rowsRead     records delivered by the source, including the ones it rejected
 * @param rowsLoaded   rows inserted or updated in the destination
 * @param rowsRejected records sent to the dead-letter table (source, transform or load)
 * @param rowsFiltered records removed by filter transforms
 * @param rowsSkipped  records older than the watermark, dropped by the incremental window
 * @param watermark    watermark after the run, or {@code null} for full syncs
 */
public record SyncResult(long rowsRead, long rowsLoaded, long rowsRejected, long rowsFiltered, long rowsSkipped,
                         String watermark) {
}
