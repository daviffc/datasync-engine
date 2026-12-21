package io.github.daviffc.datasync.source;

/**
 * What a run asks from a source.
 *
 * @param cursorField field used for incremental reads, or {@code null} for a full read
 * @param watermark   highest cursor value already loaded, or {@code null} on the first run;
 *                    sources return records whose cursor is greater than <em>or equal to</em> it,
 *                    so a record that shares the boundary value is re-read rather than lost
 */
public record ReadRequest(String cursorField, String watermark) {

    public static ReadRequest full() {
        return new ReadRequest(null, null);
    }

    public boolean incremental() {
        return cursorField != null;
    }
}
