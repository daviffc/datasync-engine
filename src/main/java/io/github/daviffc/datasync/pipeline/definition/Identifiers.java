package io.github.daviffc.datasync.pipeline.definition;

/**
 * Shared regular expressions for names that end up inside SQL statements.
 */
public final class Identifiers {

    /** A plain SQL identifier: letters, digits and underscores, not starting with a digit. */
    public static final String SQL_IDENTIFIER = "^[A-Za-z_][A-Za-z0-9_]{0,62}$";

    public static final String SQL_IDENTIFIER_MESSAGE =
            "must be a plain SQL identifier (letters, digits and '_', not starting with a digit, max 63 chars)";

    private Identifiers() {
    }
}
