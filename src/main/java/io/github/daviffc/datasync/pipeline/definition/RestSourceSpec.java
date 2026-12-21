package io.github.daviffc.datasync.pipeline.definition;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Paginated JSON REST API source.
 *
 * @param url              endpoint URL, without pagination parameters
 * @param headers          extra request headers (values may reference environment variables as {@code ${NAME}})
 * @param queryParams      fixed query parameters sent on every request
 * @param recordsPath      JSON Pointer to the array of records in the response body; empty means the body itself
 * @param pagination       how to walk through pages
 * @param incrementalParam query parameter that receives the current watermark on incremental runs
 * @param connectTimeoutMs TCP connect timeout
 * @param requestTimeoutMs timeout for a whole request/response exchange
 * @param retry            retry policy for transient failures (I/O errors, timeouts, 429 and 5xx)
 */
public record RestSourceSpec(
        @NotBlank @Pattern(regexp = "^https?://.+", message = "must be an http(s) URL") String url,
        Map<String, String> headers,
        Map<String, String> queryParams,
        @Pattern(regexp = "^$|^/.*", message = "must be empty or a JSON Pointer starting with '/'") String recordsPath,
        @Valid PaginationSpec pagination,
        String incrementalParam,
        @Positive Integer connectTimeoutMs,
        @Positive Integer requestTimeoutMs,
        @Valid RetrySpec retry) implements SourceSpec {

    public RestSourceSpec {
        headers = headers == null ? Map.of() : new LinkedHashMap<>(headers);
        queryParams = queryParams == null ? Map.of() : new LinkedHashMap<>(queryParams);
        recordsPath = recordsPath == null ? "" : recordsPath;
        pagination = pagination == null ? PaginationSpec.none() : pagination;
        connectTimeoutMs = connectTimeoutMs == null ? 5_000 : connectTimeoutMs;
        requestTimeoutMs = requestTimeoutMs == null ? 30_000 : requestTimeoutMs;
        retry = retry == null ? RetrySpec.defaults() : retry;
    }
}
