package io.github.daviffc.datasync.source.csv;

import io.github.daviffc.datasync.core.FieldType;
import io.github.daviffc.datasync.core.RejectedRecord;
import io.github.daviffc.datasync.core.ValueConversionException;
import io.github.daviffc.datasync.core.Values;
import io.github.daviffc.datasync.pipeline.definition.CsvSourceSpec;
import io.github.daviffc.datasync.source.ReadRequest;
import io.github.daviffc.datasync.source.Source;
import io.github.daviffc.datasync.source.SourceBatch;
import io.github.daviffc.datasync.source.SourceException;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;

import java.io.IOException;
import java.io.Reader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

/**
 * Reads a CSV file with a header line in two passes: the first infers a type for every column
 * from a sample of rows, the second converts and streams the rows in batches.
 * <p>
 * Rows that cannot be used are diverted instead of failing the run: a row whose number of fields
 * differs from the header, or a value that does not fit its column's inferred type (for example
 * {@code "abc"} in a column inferred as {@code LONG} from the sample).
 */
public class CsvSource implements Source {

    private final CsvSourceSpec spec;

    public CsvSource(CsvSourceSpec spec) {
        this.spec = spec;
    }

    @Override
    public void read(ReadRequest request, Consumer<SourceBatch> consumer) {
        Path path = Path.of(spec.path());
        if (!Files.isReadable(path)) {
            throw new SourceException("CSV file " + path + " does not exist or is not readable");
        }
        CSVFormat format = CSVFormat.DEFAULT.builder()
                .setDelimiter(spec.delimiter().charAt(0))
                .setHeader()
                .setSkipHeaderRecord(true)
                .setIgnoreEmptyLines(true)
                .setTrim(true)
                .build();
        try {
            Map<String, FieldType> types = inferTypes(path, format);
            stream(path, format, types, consumer);
        } catch (IOException e) {
            throw new SourceException("Could not read CSV file " + path + ": " + e.getMessage(), e);
        } catch (UncheckedIOException e) {
            throw new SourceException("Could not read CSV file " + path + ": " + e.getCause().getMessage(), e);
        } catch (IllegalArgumentException | IllegalStateException e) {
            throw new SourceException("Malformed CSV file " + path + ": " + e.getMessage(), e);
        }
    }

    /** Column types inferred from the first {@code inferenceSampleSize} well-formed rows. */
    Map<String, FieldType> inferTypes(Path path, CSVFormat format) throws IOException {
        try (Reader reader = Files.newBufferedReader(path, StandardCharsets.UTF_8);
             CSVParser parser = format.parse(reader)) {
            List<String> headers = parser.getHeaderNames();
            Map<String, FieldType> types = new LinkedHashMap<>();
            headers.forEach(header -> types.put(header, null));
            int sampled = 0;
            for (CSVRecord row : parser) {
                if (sampled >= spec.inferenceSampleSize()) {
                    break;
                }
                if (!row.isConsistent()) {
                    continue;
                }
                for (String header : headers) {
                    types.put(header, Values.widen(types.get(header), Values.inferFromText(row.get(header))));
                }
                sampled++;
            }
            types.replaceAll((header, type) -> type == null ? FieldType.TEXT : type);
            return types;
        }
    }

    private void stream(Path path, CSVFormat format, Map<String, FieldType> types, Consumer<SourceBatch> consumer)
            throws IOException {
        try (Reader reader = Files.newBufferedReader(path, StandardCharsets.UTF_8);
             CSVParser parser = format.parse(reader)) {
            List<String> headers = parser.getHeaderNames();
            List<Map<String, Object>> records = new ArrayList<>();
            List<RejectedRecord> rejected = new ArrayList<>();
            long rowNumber = 0;
            for (CSVRecord row : parser) {
                rowNumber++;
                if (!row.isConsistent()) {
                    rejected.add(reject(rowNumber, row,
                            "row has " + row.size() + " fields but the header has " + headers.size()));
                } else {
                    convert(rowNumber, row, headers, types, records, rejected);
                }
                if (records.size() + rejected.size() >= spec.batchSize()) {
                    consumer.accept(new SourceBatch(records, rejected));
                    records = new ArrayList<>();
                    rejected = new ArrayList<>();
                }
            }
            if (!records.isEmpty() || !rejected.isEmpty()) {
                consumer.accept(new SourceBatch(records, rejected));
            }
        }
    }

    private static void convert(long rowNumber, CSVRecord row, List<String> headers, Map<String, FieldType> types,
                                List<Map<String, Object>> records, List<RejectedRecord> rejected) {
        Map<String, Object> record = new LinkedHashMap<>();
        for (String header : headers) {
            String raw = row.get(header);
            if (raw == null || raw.isEmpty()) {
                record.put(header, null);
                continue;
            }
            try {
                record.put(header, Values.convert(raw, types.get(header)));
            } catch (ValueConversionException e) {
                rejected.add(reject(rowNumber, row, "column '" + header + "': " + e.getMessage()));
                return;
            }
        }
        records.add(record);
    }

    private static RejectedRecord reject(long rowNumber, CSVRecord row, String reason) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("row", rowNumber);
        payload.put("values", row.toList());
        return new RejectedRecord(RejectedRecord.Stage.SOURCE, "row " + rowNumber + ": " + reason, payload);
    }
}
