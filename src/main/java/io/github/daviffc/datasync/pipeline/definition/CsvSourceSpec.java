package io.github.daviffc.datasync.pipeline.definition;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.Size;

/**
 * CSV file source. The first line must be a header. Column types are inferred from a sample of rows.
 *
 * @param path                path of the file on the engine's filesystem
 * @param delimiter           single-character field delimiter
 * @param inferenceSampleSize number of rows used to infer column types
 * @param batchSize           rows per batch handed to the rest of the pipeline
 */
public record CsvSourceSpec(
        @NotBlank String path,
        @Size(min = 1, max = 1) String delimiter,
        @Positive Integer inferenceSampleSize,
        @Positive @Max(50_000) Integer batchSize) implements SourceSpec {

    public CsvSourceSpec {
        delimiter = delimiter == null ? "," : delimiter;
        inferenceSampleSize = inferenceSampleSize == null ? 1_000 : inferenceSampleSize;
        batchSize = batchSize == null ? 500 : batchSize;
    }
}
