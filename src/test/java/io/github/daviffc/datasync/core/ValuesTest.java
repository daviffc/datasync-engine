package io.github.daviffc.datasync.core;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ValuesTest {

    @Test
    void infersTypesFromText() {
        assertThat(Values.inferFromText("42")).isEqualTo(FieldType.LONG);
        assertThat(Values.inferFromText("-7")).isEqualTo(FieldType.LONG);
        assertThat(Values.inferFromText("19.90")).isEqualTo(FieldType.DECIMAL);
        assertThat(Values.inferFromText("TRUE")).isEqualTo(FieldType.BOOLEAN);
        assertThat(Values.inferFromText("2026-03-01")).isEqualTo(FieldType.DATE);
        assertThat(Values.inferFromText("2026-03-01T10:15:00Z")).isEqualTo(FieldType.TIMESTAMP);
        assertThat(Values.inferFromText("2026-03-01 10:15:00")).isEqualTo(FieldType.TIMESTAMP);
        assertThat(Values.inferFromText("2026-13-45")).isEqualTo(FieldType.TEXT);
        assertThat(Values.inferFromText("01234")).isEqualTo(FieldType.TEXT);
        assertThat(Values.inferFromText("Joinville")).isEqualTo(FieldType.TEXT);
        assertThat(Values.inferFromText("  ")).isNull();
    }

    @Test
    void widensToTheSmallestCommonType() {
        assertThat(Values.widen(null, FieldType.LONG)).isEqualTo(FieldType.LONG);
        assertThat(Values.widen(FieldType.LONG, FieldType.DECIMAL)).isEqualTo(FieldType.DECIMAL);
        assertThat(Values.widen(FieldType.LONG, FieldType.DOUBLE)).isEqualTo(FieldType.DOUBLE);
        assertThat(Values.widen(FieldType.DOUBLE, FieldType.DECIMAL)).isEqualTo(FieldType.DECIMAL);
        assertThat(Values.widen(FieldType.DATE, FieldType.TIMESTAMP)).isEqualTo(FieldType.TIMESTAMP);
        assertThat(Values.widen(FieldType.LONG, FieldType.BOOLEAN)).isEqualTo(FieldType.TEXT);
    }

    @Test
    void reportsTheTypeOfJavaValues() {
        assertThat(Values.typeOf(1)).isEqualTo(FieldType.LONG);
        assertThat(Values.typeOf(new BigDecimal("1.5"))).isEqualTo(FieldType.DECIMAL);
        assertThat(Values.typeOf(1.5d)).isEqualTo(FieldType.DOUBLE);
        assertThat(Values.typeOf(Instant.EPOCH)).isEqualTo(FieldType.TIMESTAMP);
        assertThat(Values.typeOf(Map.of())).isEqualTo(FieldType.JSON);
        assertThat(Values.typeOf("x")).isEqualTo(FieldType.TEXT);
        assertThat(Values.typeOf(null)).isNull();
    }

    @Test
    void convertsBetweenTypes() {
        assertThat(Values.convert("42", FieldType.LONG)).isEqualTo(42L);
        assertThat(Values.convert(new BigDecimal("42.000"), FieldType.LONG)).isEqualTo(42L);
        assertThat(Values.convert("19.90", FieldType.DECIMAL)).isEqualTo(new BigDecimal("19.90"));
        assertThat(Values.convert(3L, FieldType.DOUBLE)).isEqualTo(3.0d);
        assertThat(Values.convert("yes", FieldType.BOOLEAN)).isEqualTo(true);
        assertThat(Values.convert(0L, FieldType.BOOLEAN)).isEqualTo(false);
        assertThat(Values.convert("2026-03-01", FieldType.DATE)).isEqualTo(LocalDate.of(2026, 3, 1));
        assertThat(Values.convert("2026-03-01T10:15:00-03:00", FieldType.TIMESTAMP))
                .isEqualTo(OffsetDateTime.of(2026, 3, 1, 10, 15, 0, 0, ZoneOffset.ofHours(-3)));
        assertThat(Values.convert("2026-03-01 10:15:00", FieldType.TIMESTAMP))
                .isEqualTo(OffsetDateTime.of(2026, 3, 1, 10, 15, 0, 0, ZoneOffset.UTC));
        assertThat(Values.convert(LocalDateTime.of(2026, 3, 1, 10, 15), FieldType.TIMESTAMP))
                .isEqualTo(OffsetDateTime.of(2026, 3, 1, 10, 15, 0, 0, ZoneOffset.UTC));
        assertThat(Values.convert("{\"a\": [1, 2]}", FieldType.JSON)).isEqualTo(Map.of("a", List.of(1L, 2L)));
        assertThat(Values.convert(Map.of("a", 1), FieldType.TEXT)).isEqualTo("{\"a\":1}");
        assertThat(Values.convert(new BigDecimal("1E+3"), FieldType.TEXT)).isEqualTo("1000");
        assertThat(Values.convert(null, FieldType.LONG)).isNull();
    }

    @Test
    void rejectsValuesThatDoNotFit() {
        assertThatThrownBy(() -> Values.convert("abc", FieldType.LONG))
                .isInstanceOf(ValueConversionException.class)
                .hasMessage("cannot convert 'abc' to LONG");
        assertThatThrownBy(() -> Values.convert("1.5", FieldType.LONG)).isInstanceOf(ValueConversionException.class);
        assertThatThrownBy(() -> Values.convert("maybe", FieldType.BOOLEAN)).isInstanceOf(ValueConversionException.class);
        assertThatThrownBy(() -> Values.convert("31/12/2026", FieldType.DATE)).isInstanceOf(ValueConversionException.class);
        assertThatThrownBy(() -> Values.convert("{broken", FieldType.JSON)).isInstanceOf(ValueConversionException.class);
        assertThatThrownBy(() -> Values.convert(Double.NaN, FieldType.DECIMAL)).isInstanceOf(ValueConversionException.class);
    }

    @Test
    void comparesByMeaning() {
        assertThat(Values.compare(10L, new BigDecimal("9.99"))).isPositive();
        assertThat(Values.compare("10", "9")).isPositive();
        assertThat(Values.compare("b", "a")).isPositive();
        assertThat(Values.compare("2026-03-01T10:00:00Z", "2026-03-01T08:00:00-03:00")).isNegative();
        assertThat(Values.compare(OffsetDateTime.of(2026, 3, 1, 0, 0, 0, 0, ZoneOffset.UTC), "2026-03-01")).isZero();
        assertThat(Values.compare(LocalDate.of(2026, 3, 2), "2026-03-01")).isPositive();
        assertThat(Values.compare(true, "false")).isPositive();
        assertThatThrownBy(() -> Values.compare(OffsetDateTime.now(ZoneOffset.UTC), 5L))
                .isInstanceOf(ValueConversionException.class);
    }
}
