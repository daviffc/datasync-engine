package io.github.daviffc.datasync.core;

import java.util.Map;

/**
 * A record that could not move forward, with the stage that rejected it and why.
 * Rejected records are written to the dead-letter table instead of failing the run.
 *
 * @param payload the record (or the raw input) as it was when it was rejected
 */
public record RejectedRecord(Stage stage, String reason, Map<String, Object> payload) {

    public enum Stage {
        SOURCE,
        TRANSFORM,
        LOAD
    }
}
