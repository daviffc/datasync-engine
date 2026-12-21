package io.github.daviffc.datasync.pipeline.definition;

public enum FilterOperator {
    EQ,
    NE,
    GT,
    GTE,
    LT,
    LTE,
    IN,
    IS_NULL,
    NOT_NULL;

    public boolean requiresValue() {
        return this != IS_NULL && this != NOT_NULL;
    }
}
