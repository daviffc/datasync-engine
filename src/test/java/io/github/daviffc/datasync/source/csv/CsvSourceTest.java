package io.github.daviffc.datasync.source.csv;

import io.github.daviffc.datasync.core.RejectedRecord;
import io.github.daviffc.datasync.pipeline.definition.CsvSourceSpec;
import io.github.daviffc.datasync.source.ReadRequest;
import io.github.daviffc.datasync.source.SourceBatch;
import io.github.daviffc.datasync.source.SourceException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CsvSourceTest {

    @TempDir
    Path dir;

    @Test
    void infersColumnTypesAndConvertsValues() throws IOException {
        Path file = write("""
                id,customer,total,paid,order_date,updated_at,zip_code,notes
                1,Loja Fictícia A,199.90,true,2026-03-01,2026-03-01T10:00:00Z,01234,
                2,"Mercado Fictício, Filial 2",15.00,false,2026-03-02,2026-03-02T11:30:00Z,89201,"multi
                line note"
                """);

        List<SourceBatch> batches = read(spec(file, ",", 1_000, 500));

        assertThat(batches).hasSize(1);
        Map<String, Object> first = batches.get(0).records().get(0);
        assertThat(first.get("id")).isEqualTo(1L);
        assertThat((BigDecimal) first.get("total")).isEqualByComparingTo("199.90");
        assertThat(first.get("paid")).isEqualTo(true);
        assertThat(first.get("order_date")).isEqualTo(LocalDate.of(2026, 3, 1));
        assertThat(first.get("updated_at")).isEqualTo(OffsetDateTime.of(2026, 3, 1, 10, 0, 0, 0, ZoneOffset.UTC));
        assertThat(first.get("zip_code")).isEqualTo("01234");
        assertThat(first).containsEntry("notes", null);
        Map<String, Object> second = batches.get(0).records().get(1);
        assertThat(second.get("customer")).isEqualTo("Mercado Fictício, Filial 2");
        assertThat(second.get("notes")).isEqualTo("multi\nline note");
    }

    @Test
    void emitsBatchesOfTheConfiguredSize() throws IOException {
        StringBuilder content = new StringBuilder("id,name\n");
        for (int i = 1; i <= 7; i++) {
            content.append(i).append(",Fictitious ").append(i).append('\n');
        }

        List<SourceBatch> batches = read(spec(write(content.toString()), ",", 1_000, 3));

        assertThat(batches).extracting(b -> b.records().size()).containsExactly(3, 3, 1);
    }

    @Test
    void divertsRowsThatDoNotMatchTheInferredTypeOrTheHeader() throws IOException {
        Path file = write("""
                id,amount
                1,10
                2,20
                3,abc
                4
                5,50
                """);

        List<SourceBatch> batches = read(spec(file, ",", 2, 500));

        List<Map<String, Object>> records = batches.stream().flatMap(b -> b.records().stream()).toList();
        List<RejectedRecord> rejected = batches.stream().flatMap(b -> b.rejected().stream()).toList();
        assertThat(records).extracting(r -> r.get("id")).containsExactly(1L, 2L, 5L);
        assertThat(rejected).hasSize(2);
        assertThat(rejected.get(0).stage()).isEqualTo(RejectedRecord.Stage.SOURCE);
        assertThat(rejected.get(0).reason()).isEqualTo("row 3: column 'amount': cannot convert 'abc' to LONG");
        assertThat(rejected.get(0).payload()).containsEntry("row", 3L).containsEntry("values", List.of("3", "abc"));
        assertThat(rejected.get(1).reason()).isEqualTo("row 4: row has 1 fields but the header has 2");
    }

    @Test
    void columnBecomesTextWhenTheSampleMixesTypes() throws IOException {
        Path file = write("""
                code
                10
                A-7
                """);

        List<SourceBatch> batches = read(spec(file, ",", 1_000, 500));

        assertThat(batches.get(0).records()).extracting(r -> r.get("code")).containsExactly("10", "A-7");
        assertThat(batches.get(0).rejected()).isEmpty();
    }

    @Test
    void supportsOtherDelimiters() throws IOException {
        Path file = write("""
                id;city
                1;Joinville
                """);

        List<SourceBatch> batches = read(spec(file, ";", 1_000, 500));

        assertThat(batches.get(0).records().get(0)).containsEntry("city", "Joinville");
    }

    @Test
    void headerOnlyFileProducesNoBatches() throws IOException {
        assertThat(read(spec(write("id,name\n"), ",", 1_000, 500))).isEmpty();
    }

    @Test
    void failsWhenTheFileIsMissing() {
        CsvSourceSpec spec = spec(dir.resolve("missing.csv"), ",", 1_000, 500);

        assertThatThrownBy(() -> read(spec))
                .isInstanceOf(SourceException.class)
                .hasMessageContaining("does not exist");
    }

    private Path write(String content) throws IOException {
        Path file = Files.createTempFile(dir, "data", ".csv");
        Files.writeString(file, content);
        return file;
    }

    private static CsvSourceSpec spec(Path file, String delimiter, int sampleSize, int batchSize) {
        return new CsvSourceSpec(file.toString(), delimiter, sampleSize, batchSize);
    }

    private static List<SourceBatch> read(CsvSourceSpec spec) {
        List<SourceBatch> batches = new ArrayList<>();
        new CsvSource(spec).read(ReadRequest.full(), batches::add);
        return batches;
    }
}
