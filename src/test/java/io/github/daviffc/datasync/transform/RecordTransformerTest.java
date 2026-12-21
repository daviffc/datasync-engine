package io.github.daviffc.datasync.transform;

import io.github.daviffc.datasync.core.FieldType;
import io.github.daviffc.datasync.core.RejectedRecord;
import io.github.daviffc.datasync.pipeline.definition.FilterOperator;
import io.github.daviffc.datasync.pipeline.definition.TransformSpec;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class RecordTransformerTest {

    @Nested
    class Rename {

        @Test
        void renamesAFieldAndKeepsItsPosition() {
            Map<String, Object> result = single(new TransformSpec.Rename("fullName", "full_name"),
                    record("id", 1L, "fullName", "Ana (fictitious)", "city", "Joinville"));

            assertThat(result).containsExactly(
                    Map.entry("id", 1L), Map.entry("full_name", "Ana (fictitious)"), Map.entry("city", "Joinville"));
        }

        @Test
        void leavesRecordsWithoutTheFieldUnchanged() {
            Map<String, Object> result = single(new TransformSpec.Rename("missing", "other"), record("id", 1L));

            assertThat(result).containsExactly(Map.entry("id", 1L));
        }

        @Test
        void replacesAnExistingTargetField() {
            Map<String, Object> result = single(new TransformSpec.Rename("new_name", "name"),
                    record("name", "old", "new_name", "new"));

            assertThat(result).containsExactly(Map.entry("name", "new"));
        }
    }

    @Test
    void dropRemovesFields() {
        Map<String, Object> result = single(new TransformSpec.Drop(List.of("password_hash", "internal_notes")),
                record("id", 1L, "password_hash", "x", "internal_notes", "y", "name", "Ana"));

        assertThat(result).containsOnlyKeys("id", "name");
    }

    @Nested
    class Cast {

        @Test
        void convertsTheValue() {
            Map<String, Object> result = single(new TransformSpec.Cast("updated_at", FieldType.TIMESTAMP),
                    record("updated_at", "2026-03-01T10:00:00Z"));

            assertThat(result.get("updated_at")).isEqualTo(OffsetDateTime.of(2026, 3, 1, 10, 0, 0, 0, ZoneOffset.UTC));
        }

        @Test
        void keepsNullsAsNull() {
            assertThat(single(new TransformSpec.Cast("amount", FieldType.DECIMAL), record("amount", null)))
                    .containsEntry("amount", null);
        }

        @Test
        void rejectsRecordsThatCannotBeConvertedAndKeepsTheOriginalPayload() {
            RecordTransformer transformer = RecordTransformer.of(List.of(
                    new TransformSpec.Rename("value", "amount"),
                    new TransformSpec.Cast("amount", FieldType.LONG)));

            RecordTransformer.Result result = transformer.apply(List.of(record("value", "12"), record("value", "twelve")));

            assertThat(result.records()).containsExactly(record("amount", 12L));
            assertThat(result.rejected()).singleElement().satisfies(rejected -> {
                assertThat(rejected.stage()).isEqualTo(RejectedRecord.Stage.TRANSFORM);
                assertThat(rejected.reason()).isEqualTo("transform #2 (cast): cast of 'amount' failed: cannot convert 'twelve' to LONG");
                assertThat(rejected.payload()).isEqualTo(record("value", "twelve"));
            });
        }
    }

    @Test
    void defaultFillsMissingAndNullValuesOnly() {
        RecordTransformer transformer = RecordTransformer.of(List.of(new TransformSpec.DefaultValue("country", "BR")));

        RecordTransformer.Result result = transformer.apply(List.of(
                record("id", 1L), record("id", 2L, "country", null), record("id", 3L, "country", "PT")));

        assertThat(result.records()).extracting(r -> r.get("country")).containsExactly("BR", "BR", "PT");
    }

    @Nested
    class Filter {

        private final List<Map<String, Object>> orders = List.of(
                record("id", 1L, "status", "paid", "total", new BigDecimal("10.00"), "created_at", "2026-03-01T10:00:00Z"),
                record("id", 2L, "status", "cancelled", "total", new BigDecimal("250.00"), "created_at", "2026-03-05T10:00:00Z"),
                record("id", 3L, "status", null, "total", new BigDecimal("99.90"), "created_at", "2026-03-09T10:00:00Z"));

        @Test
        void equality() {
            assertThat(filter("status", FilterOperator.EQ, "paid")).containsExactly(1L);
        }

        @Test
        void inequalityKeepsNulls() {
            assertThat(filter("status", FilterOperator.NE, "cancelled")).containsExactly(1L, 3L);
        }

        @Test
        void numericComparisonsIgnoreJavaTypes() {
            assertThat(filter("total", FilterOperator.GT, 99)).containsExactly(2L, 3L);
            assertThat(filter("total", FilterOperator.LTE, "99.9")).containsExactly(1L, 3L);
        }

        @Test
        void timestampsCompareChronologically() {
            assertThat(filter("created_at", FilterOperator.GTE, "2026-03-05")).containsExactly(2L, 3L);
            assertThat(filter("created_at", FilterOperator.LT, "2026-03-05T07:00:00-03:00")).containsExactly(1L);
        }

        @Test
        void inMatchesAnyListedValue() {
            assertThat(filter("status", FilterOperator.IN, List.of("paid", "cancelled"))).containsExactly(1L, 2L);
        }

        @Test
        void nullChecks() {
            assertThat(filter("status", FilterOperator.IS_NULL, null)).containsExactly(3L);
            assertThat(filter("status", FilterOperator.NOT_NULL, null)).containsExactly(1L, 2L);
        }

        @Test
        void countsFilteredRecords() {
            RecordTransformer.Result result = RecordTransformer.of(
                    List.of(new TransformSpec.Filter("status", FilterOperator.EQ, "paid"))).apply(orders);

            assertThat(result.filtered()).isEqualTo(2);
            assertThat(result.rejected()).isEmpty();
        }

        @Test
        void rejectsValuesThatCannotBeCompared() {
            RecordTransformer.Result result = RecordTransformer.of(
                    List.of(new TransformSpec.Filter("created_at", FilterOperator.GT, 5))).apply(orders);

            assertThat(result.rejected()).hasSize(3);
            assertThat(result.rejected().get(0).reason()).startsWith("transform #1 (filter): filter on 'created_at' cannot compare");
        }

        private List<Object> filter(String field, FilterOperator op, Object value) {
            return RecordTransformer.of(List.of(new TransformSpec.Filter(field, op, value))).apply(orders).records()
                    .stream().map(r -> r.get("id")).toList();
        }
    }

    @Test
    void deriveRendersATemplate() {
        Map<String, Object> result = single(new TransformSpec.Derive("display_name", "${last_name}, ${first_name} ${middle}"),
                record("first_name", "Ana", "last_name", "Silva", "middle", null));

        assertThat(result.get("display_name")).isEqualTo("Silva, Ana ");
    }

    @Test
    void deriveHandlesDollarSignsInValues() {
        Map<String, Object> result = single(new TransformSpec.Derive("label", "price: ${price}"), record("price", "$10"));

        assertThat(result.get("label")).isEqualTo("price: $10");
    }

    @Test
    void rulesRunInDeclarationOrder() {
        RecordTransformer transformer = RecordTransformer.of(List.of(
                new TransformSpec.Rename("amount_cents", "amount"),
                new TransformSpec.Cast("amount", FieldType.LONG),
                new TransformSpec.Filter("amount", FilterOperator.GTE, 1_000),
                new TransformSpec.Derive("summary", "${id}: ${amount}"),
                new TransformSpec.Drop(List.of("amount"))));

        RecordTransformer.Result result = transformer.apply(List.of(
                record("id", 1L, "amount_cents", "500"),
                record("id", 2L, "amount_cents", "1500")));

        assertThat(result.records()).containsExactly(record("id", 2L, "summary", "2: 1500"));
        assertThat(result.filtered()).isEqualTo(1);
    }

    @Test
    void doesNotMutateTheInputRecords() {
        Map<String, Object> input = record("a", 1L);

        RecordTransformer.of(List.of(new TransformSpec.DefaultValue("b", 2), new TransformSpec.Drop(List.of("a"))))
                .apply(List.of(input));

        assertThat(input).containsExactly(Map.entry("a", 1L));
    }

    private static Map<String, Object> single(TransformSpec spec, Map<String, Object> record) {
        RecordTransformer.Result result = RecordTransformer.of(List.of(spec)).apply(List.of(record));
        assertThat(result.records()).hasSize(1);
        return result.records().get(0);
    }

    private static Map<String, Object> record(Object... keyValues) {
        Map<String, Object> record = new LinkedHashMap<>();
        for (int i = 0; i < keyValues.length; i += 2) {
            record.put((String) keyValues[i], keyValues[i + 1]);
        }
        return record;
    }
}
