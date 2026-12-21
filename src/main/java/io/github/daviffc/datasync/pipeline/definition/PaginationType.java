package io.github.daviffc.datasync.pipeline.definition;

public enum PaginationType {
    /** A single request returns every record. */
    NONE,
    /** Page number and page size parameters ({@code ?page=1&size=100}). */
    PAGE,
    /** Offset and limit parameters ({@code ?offset=0&limit=100}). */
    OFFSET,
    /** Opaque cursor returned by the API and sent back on the next request. */
    CURSOR
}
