package io.github.daviffc.datasync.source;

import io.github.daviffc.datasync.core.RejectedRecord;

import java.util.List;
import java.util.Map;

/**
 * A group of records read together (one API page, one JDBC fetch, N lines of a file).
 * A batch is the unit the engine transforms, loads and commits.
 */
public record SourceBatch(List<Map<String, Object>> records, List<RejectedRecord> rejected) {

    public SourceBatch {
        records = List.copyOf(records);
        rejected = List.copyOf(rejected);
    }

    public boolean isEmpty() {
        return records.isEmpty() && rejected.isEmpty();
    }
}
