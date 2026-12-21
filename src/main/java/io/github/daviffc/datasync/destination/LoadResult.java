package io.github.daviffc.datasync.destination;

import io.github.daviffc.datasync.core.RejectedRecord;

import java.util.List;

/**
 * @param loaded   rows inserted or updated
 * @param rejected rows the destination refused, with the reason
 */
public record LoadResult(int loaded, List<RejectedRecord> rejected) {

    public LoadResult {
        rejected = List.copyOf(rejected);
    }
}
