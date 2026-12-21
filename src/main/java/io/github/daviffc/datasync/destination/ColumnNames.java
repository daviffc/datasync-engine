package io.github.daviffc.datasync.destination;

import java.util.Locale;

/**
 * Maps record field names to PostgreSQL column names: lowercase, every character outside
 * {@code [a-z0-9_]} replaced by {@code _}, a leading digit prefixed with {@code _}, at most 63 chars.
 * {@code "First Name"} becomes {@code first_name} and {@code "createdAt"} becomes {@code createdat}.
 */
public final class ColumnNames {

    static final int MAX_LENGTH = 63;

    private ColumnNames() {
    }

    public static String normalize(String field) {
        String lower = field.trim().toLowerCase(Locale.ROOT).replaceAll("[^a-z0-9_]", "_");
        if (lower.isEmpty()) {
            lower = "_";
        }
        if (Character.isDigit(lower.charAt(0))) {
            lower = "_" + lower;
        }
        return lower.length() > MAX_LENGTH ? lower.substring(0, MAX_LENGTH) : lower;
    }

    static String quote(String identifier) {
        return '"' + identifier.replace("\"", "\"\"") + '"';
    }
}
