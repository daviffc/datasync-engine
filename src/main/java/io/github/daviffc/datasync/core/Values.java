package io.github.daviffc.datasync.core;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * Type inference and conversion shared by sources, transforms and the destination.
 * Timestamps are normalized to {@link OffsetDateTime}; values without an offset are taken as UTC.
 */
public final class Values {

    private static final Pattern INTEGER = Pattern.compile("[-+]?(0|[1-9]\\d{0,17})");
    private static final Pattern DECIMAL = Pattern.compile("[-+]?(0|[1-9]\\d*)\\.\\d+");
    private static final Pattern DATE = Pattern.compile("\\d{4}-\\d{2}-\\d{2}");

    private Values() {
    }

    /** Logical type of a Java value, or {@code null} for {@code null}. */
    public static FieldType typeOf(Object value) {
        return switch (value) {
            case null -> null;
            case Boolean b -> FieldType.BOOLEAN;
            case Long l -> FieldType.LONG;
            case Integer i -> FieldType.LONG;
            case Short s -> FieldType.LONG;
            case Byte b -> FieldType.LONG;
            case BigInteger b -> FieldType.DECIMAL;
            case BigDecimal b -> FieldType.DECIMAL;
            case Double d -> FieldType.DOUBLE;
            case Float f -> FieldType.DOUBLE;
            case LocalDate d -> FieldType.DATE;
            case OffsetDateTime t -> FieldType.TIMESTAMP;
            case ZonedDateTime t -> FieldType.TIMESTAMP;
            case LocalDateTime t -> FieldType.TIMESTAMP;
            case Instant t -> FieldType.TIMESTAMP;
            case Timestamp t -> FieldType.TIMESTAMP;
            case Map<?, ?> m -> FieldType.JSON;
            case List<?> l -> FieldType.JSON;
            default -> FieldType.TEXT;
        };
    }

    /**
     * Most specific type that represents a piece of text, used for CSV columns.
     * Numbers with leading zeros (zip codes, document numbers) stay text so the zeros survive.
     */
    public static FieldType inferFromText(String text) {
        if (text == null || text.isBlank()) {
            return null;
        }
        String value = text.trim();
        String lower = value.toLowerCase(Locale.ROOT);
        if (lower.equals("true") || lower.equals("false")) {
            return FieldType.BOOLEAN;
        }
        if (INTEGER.matcher(value).matches()) {
            return FieldType.LONG;
        }
        if (DECIMAL.matcher(value).matches()) {
            return FieldType.DECIMAL;
        }
        if (DATE.matcher(value).matches() && parsesAs(value, FieldType.DATE)) {
            return FieldType.DATE;
        }
        if (value.length() >= 16 && DATE.matcher(value.substring(0, 10)).matches() && parsesAs(value, FieldType.TIMESTAMP)) {
            return FieldType.TIMESTAMP;
        }
        return FieldType.TEXT;
    }

    /** Smallest type that can hold values of both types. */
    public static FieldType widen(FieldType a, FieldType b) {
        if (a == null) {
            return b;
        }
        if (b == null || a == b) {
            return a;
        }
        if (isNumeric(a) && isNumeric(b)) {
            return (a == FieldType.DOUBLE && b == FieldType.LONG) || (a == FieldType.LONG && b == FieldType.DOUBLE)
                    ? FieldType.DOUBLE
                    : FieldType.DECIMAL;
        }
        if ((a == FieldType.DATE && b == FieldType.TIMESTAMP) || (a == FieldType.TIMESTAMP && b == FieldType.DATE)) {
            return FieldType.TIMESTAMP;
        }
        return FieldType.TEXT;
    }

    public static boolean isNumeric(FieldType type) {
        return type == FieldType.LONG || type == FieldType.DECIMAL || type == FieldType.DOUBLE;
    }

    /**
     * Converts a value to the Java representation of {@code type}: Boolean, Long, BigDecimal, Double,
     * String, LocalDate, OffsetDateTime, or Map/List for JSON.
     *
     * @throws ValueConversionException when the value cannot be represented in that type
     */
    public static Object convert(Object value, FieldType type) {
        if (value == null) {
            return null;
        }
        try {
            return switch (type) {
                case BOOLEAN -> toBoolean(value);
                case LONG -> toLong(value);
                case DECIMAL -> toDecimal(value);
                case DOUBLE -> toDecimal(value).doubleValue();
                case TEXT -> toText(value);
                case DATE -> toDate(value);
                case TIMESTAMP -> toTimestamp(value);
                case JSON -> value instanceof String s ? JsonValues.parse(s) : value;
            };
        } catch (ValueConversionException e) {
            throw e;
        } catch (ArithmeticException | IllegalArgumentException | DateTimeParseException e) {
            throw cannotConvert(value, type);
        }
    }

    /**
     * Compares two non-null values by meaning rather than by Java type: numbers numerically,
     * dates and timestamps chronologically (text is parsed when the other side is temporal), and
     * two texts that both look like numbers or timestamps as numbers or timestamps.
     *
     * @throws ValueConversionException when the values cannot be brought to a common type
     */
    public static int compare(Object left, Object right) {
        FieldType target = comparisonType(typeOf(left), typeOf(right), left, right);
        Object l = convert(left, target);
        Object r = convert(right, target);
        return switch (target) {
            case DECIMAL -> ((BigDecimal) l).compareTo((BigDecimal) r);
            case TIMESTAMP -> ((OffsetDateTime) l).toInstant().compareTo(((OffsetDateTime) r).toInstant());
            case DATE -> ((LocalDate) l).compareTo((LocalDate) r);
            case BOOLEAN -> Boolean.compare((Boolean) l, (Boolean) r);
            default -> toText(l).compareTo(toText(r));
        };
    }

    private static FieldType comparisonType(FieldType left, FieldType right, Object l, Object r) {
        if (left == FieldType.TEXT && right == FieldType.TEXT) {
            FieldType inferred = widen(inferFromText((String) l), inferFromText((String) r));
            if (inferred != null && (isNumeric(inferred) || inferred == FieldType.DATE || inferred == FieldType.TIMESTAMP)) {
                return isNumeric(inferred) ? FieldType.DECIMAL : inferred;
            }
            return FieldType.TEXT;
        }
        if (isNumeric(left) || isNumeric(right)) {
            return FieldType.DECIMAL;
        }
        if (left == FieldType.TIMESTAMP || right == FieldType.TIMESTAMP) {
            return FieldType.TIMESTAMP;
        }
        if (left == FieldType.DATE || right == FieldType.DATE) {
            return FieldType.DATE;
        }
        if (left == FieldType.BOOLEAN || right == FieldType.BOOLEAN) {
            return FieldType.BOOLEAN;
        }
        return FieldType.TEXT;
    }

    /** Text form used for watermarks and template rendering. */
    public static String toText(Object value) {
        return switch (value) {
            case null -> null;
            case String s -> s;
            case BigDecimal d -> d.toPlainString();
            case Map<?, ?> m -> JsonValues.write(m);
            case List<?> l -> JsonValues.write(l);
            case Timestamp t -> toTimestamp(t).toString();
            default -> value.toString();
        };
    }

    private static boolean parsesAs(String value, FieldType type) {
        try {
            convert(value, type);
            return true;
        } catch (ValueConversionException e) {
            return false;
        }
    }

    private static Boolean toBoolean(Object value) {
        if (value instanceof Boolean b) {
            return b;
        }
        if (value instanceof Number n && (n.intValue() == 0 || n.intValue() == 1) && n.doubleValue() == n.intValue()) {
            return n.intValue() == 1;
        }
        if (value instanceof String s) {
            switch (s.trim().toLowerCase(Locale.ROOT)) {
                case "true", "t", "yes", "y", "1" -> {
                    return true;
                }
                case "false", "f", "no", "n", "0" -> {
                    return false;
                }
                default -> {
                }
            }
        }
        throw cannotConvert(value, FieldType.BOOLEAN);
    }

    private static Long toLong(Object value) {
        if (value instanceof Long l) {
            return l;
        }
        if (value instanceof Integer || value instanceof Short || value instanceof Byte) {
            return ((Number) value).longValue();
        }
        if (value instanceof Number || value instanceof String) {
            return toDecimal(value).stripTrailingZeros().longValueExact();
        }
        throw cannotConvert(value, FieldType.LONG);
    }

    private static BigDecimal toDecimal(Object value) {
        return switch (value) {
            case BigDecimal d -> d;
            case BigInteger i -> new BigDecimal(i);
            case Long l -> BigDecimal.valueOf(l);
            case Integer i -> BigDecimal.valueOf(i);
            case Double d -> {
                if (d.isNaN() || d.isInfinite()) {
                    throw cannotConvert(value, FieldType.DECIMAL);
                }
                yield BigDecimal.valueOf(d);
            }
            case Number n -> new BigDecimal(n.toString());
            case String s -> new BigDecimal(s.trim());
            default -> throw cannotConvert(value, FieldType.DECIMAL);
        };
    }

    private static LocalDate toDate(Object value) {
        return switch (value) {
            case LocalDate d -> d;
            case LocalDateTime t -> t.toLocalDate();
            case OffsetDateTime t -> t.toLocalDate();
            case ZonedDateTime t -> t.toLocalDate();
            case String s -> {
                String trimmed = s.trim();
                yield trimmed.length() > 10 ? toTimestamp(trimmed).toLocalDate() : LocalDate.parse(trimmed);
            }
            default -> throw cannotConvert(value, FieldType.DATE);
        };
    }

    private static OffsetDateTime toTimestamp(Object value) {
        return switch (value) {
            case OffsetDateTime t -> t;
            case ZonedDateTime t -> t.toOffsetDateTime();
            case Instant t -> t.atOffset(ZoneOffset.UTC);
            case LocalDateTime t -> t.atOffset(ZoneOffset.UTC);
            case LocalDate d -> d.atStartOfDay().atOffset(ZoneOffset.UTC);
            case Timestamp t -> t.toInstant().atOffset(ZoneOffset.UTC);
            case String s -> parseTimestamp(s.trim());
            default -> throw cannotConvert(value, FieldType.TIMESTAMP);
        };
    }

    private static OffsetDateTime parseTimestamp(String text) {
        String iso = text.length() > 10 && text.charAt(10) == ' ' ? text.substring(0, 10) + "T" + text.substring(11) : text;
        try {
            return OffsetDateTime.parse(iso);
        } catch (DateTimeParseException withoutOffset) {
            try {
                return LocalDateTime.parse(iso).atOffset(ZoneOffset.UTC);
            } catch (DateTimeParseException notDateTime) {
                return LocalDate.parse(iso).atStartOfDay().atOffset(ZoneOffset.UTC);
            }
        }
    }

    private static ValueConversionException cannotConvert(Object value, FieldType type) {
        String text = String.valueOf(value);
        if (text.length() > 60) {
            text = text.substring(0, 60) + "...";
        }
        return new ValueConversionException("cannot convert '" + text + "' to " + type);
    }
}
