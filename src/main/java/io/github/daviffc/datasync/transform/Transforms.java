package io.github.daviffc.datasync.transform;

import io.github.daviffc.datasync.core.FieldType;
import io.github.daviffc.datasync.core.ValueConversionException;
import io.github.daviffc.datasync.core.Values;
import io.github.daviffc.datasync.pipeline.definition.FilterOperator;
import io.github.daviffc.datasync.pipeline.definition.TransformSpec;

import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Compiles declarative {@link TransformSpec} rules into executable {@link Transform}s.
 */
final class Transforms {

    private static final Pattern PLACEHOLDER = Pattern.compile("\\$\\{([^}]+)}");

    private Transforms() {
    }

    static Transform compile(TransformSpec spec) {
        return switch (spec) {
            case TransformSpec.Rename rename -> rename(rename.from(), rename.to());
            case TransformSpec.Drop drop -> drop(drop.fields());
            case TransformSpec.Cast cast -> cast(cast.field(), cast.to());
            case TransformSpec.DefaultValue defaultValue -> defaultValue(defaultValue.field(), defaultValue.value());
            case TransformSpec.Filter filter -> filter(filter.field(), filter.op(), filter.value());
            case TransformSpec.Derive derive -> derive(derive.field(), derive.template());
        };
    }

    /** Renames a field in place, keeping its position. Records without the field pass unchanged. */
    static Transform rename(String from, String to) {
        return record -> {
            if (!record.containsKey(from) || from.equals(to)) {
                return record;
            }
            Map<String, Object> result = new LinkedHashMap<>();
            record.forEach((key, value) -> {
                if (key.equals(from)) {
                    result.put(to, value);
                } else if (!key.equals(to)) {
                    result.put(key, value);
                }
            });
            return result;
        };
    }

    static Transform drop(List<String> fields) {
        Set<String> dropped = new HashSet<>(fields);
        return record -> {
            Map<String, Object> result = new LinkedHashMap<>(record);
            result.keySet().removeAll(dropped);
            return result;
        };
    }

    static Transform cast(String field, FieldType type) {
        return record -> {
            Object value = record.get(field);
            if (value == null) {
                return record;
            }
            Map<String, Object> result = new LinkedHashMap<>(record);
            try {
                result.put(field, Values.convert(value, type));
            } catch (ValueConversionException e) {
                throw new TransformException("cast of '" + field + "' failed: " + e.getMessage());
            }
            return result;
        };
    }

    static Transform defaultValue(String field, Object value) {
        return record -> {
            if (record.get(field) != null) {
                return record;
            }
            Map<String, Object> result = new LinkedHashMap<>(record);
            result.put(field, value);
            return result;
        };
    }

    /**
     * Keeps records for which {@code field op value} holds. A missing or null field only matches
     * {@code is_null} and {@code ne}. Values are compared by meaning (see {@link Values#compare}).
     */
    static Transform filter(String field, FilterOperator op, Object expected) {
        return record -> matches(record.get(field), op, expected, field) ? record : null;
    }

    private static boolean matches(Object actual, FilterOperator op, Object expected, String field) {
        if (op == FilterOperator.IS_NULL) {
            return actual == null;
        }
        if (op == FilterOperator.NOT_NULL) {
            return actual != null;
        }
        if (actual == null) {
            return op == FilterOperator.NE;
        }
        try {
            return switch (op) {
                case EQ -> equal(actual, expected);
                case NE -> !equal(actual, expected);
                case GT -> Values.compare(actual, expected) > 0;
                case GTE -> Values.compare(actual, expected) >= 0;
                case LT -> Values.compare(actual, expected) < 0;
                case LTE -> Values.compare(actual, expected) <= 0;
                case IN -> expected instanceof Collection<?> options
                        ? options.stream().anyMatch(option -> equal(actual, option))
                        : equal(actual, expected);
                case IS_NULL, NOT_NULL -> throw new IllegalStateException("handled above");
            };
        } catch (ValueConversionException e) {
            throw new TransformException("filter on '" + field + "' cannot compare '" + actual + "' with '"
                    + expected + "': " + e.getMessage());
        }
    }

    private static boolean equal(Object actual, Object expected) {
        if (expected == null) {
            return false;
        }
        try {
            return Values.compare(actual, expected) == 0;
        } catch (ValueConversionException e) {
            return Objects.equals(Values.toText(actual), Values.toText(expected));
        }
    }

    /** Sets {@code field} from a {@code ${name}} template; missing or null names render as empty text. */
    static Transform derive(String field, String template) {
        return record -> {
            Matcher matcher = PLACEHOLDER.matcher(template);
            StringBuilder rendered = new StringBuilder();
            while (matcher.find()) {
                Object value = record.get(matcher.group(1).trim());
                matcher.appendReplacement(rendered, Matcher.quoteReplacement(value == null ? "" : Values.toText(value)));
            }
            matcher.appendTail(rendered);
            Map<String, Object> result = new LinkedHashMap<>(record);
            result.put(field, rendered.toString());
            return result;
        };
    }
}
