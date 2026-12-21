package io.github.daviffc.datasync.source.rest;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import io.github.daviffc.datasync.core.RejectedRecord;
import io.github.daviffc.datasync.pipeline.definition.PaginationSpec;
import io.github.daviffc.datasync.pipeline.definition.RestSourceSpec;
import io.github.daviffc.datasync.pipeline.definition.RetrySpec;
import io.github.daviffc.datasync.source.ReadRequest;
import io.github.daviffc.datasync.source.Sleeper;
import io.github.daviffc.datasync.source.Source;
import io.github.daviffc.datasync.source.SourceBatch;
import io.github.daviffc.datasync.source.SourceException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;

/**
 * Reads JSON records from a paginated HTTP API.
 * <p>
 * Every request is retried on I/O errors, timeouts, HTTP 408, 429 and 5xx with exponential backoff.
 * A {@code Retry-After} header (seconds or HTTP date) overrides the computed backoff, capped at
 * {@link #MAX_RETRY_AFTER}. Each page becomes one {@link SourceBatch}.
 */
public class RestSource implements Source {

    static final Duration MAX_RETRY_AFTER = Duration.ofMinutes(15);
    static final int MAX_PAGES = 100_000;

    private static final Logger log = LoggerFactory.getLogger(RestSource.class);
    private static final Set<Integer> RETRYABLE_STATUS = Set.of(408, 429, 500, 502, 503, 504);
    private static final ObjectMapper MAPPER = JsonMapper.builder()
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
            .build();

    private final RestSourceSpec spec;
    private final Sleeper sleeper;
    private final Clock clock;
    private final UnaryOperator<String> placeholderResolver;

    public RestSource(RestSourceSpec spec, Sleeper sleeper, Clock clock, UnaryOperator<String> placeholderResolver) {
        this.spec = spec;
        this.sleeper = sleeper;
        this.clock = clock;
        this.placeholderResolver = placeholderResolver;
    }

    @Override
    public void read(ReadRequest request, Consumer<SourceBatch> consumer) {
        Map<String, String> headers = resolveHeaders();
        try (HttpClient client = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofMillis(spec.connectTimeoutMs()))
                .followRedirects(HttpClient.Redirect.NORMAL)
                .build()) {
            Map<String, String> baseParams = new LinkedHashMap<>(spec.queryParams());
            if (request.watermark() != null && spec.incrementalParam() != null && !spec.incrementalParam().isBlank()) {
                baseParams.put(spec.incrementalParam(), request.watermark());
            }
            PaginationSpec pagination = spec.pagination();
            switch (pagination.type()) {
                case NONE -> emit(fetchPage(client, headers, baseParams), consumer);
                case PAGE -> readPageNumbers(client, headers, baseParams, pagination, consumer);
                case OFFSET -> readOffsets(client, headers, baseParams, pagination, consumer);
                case CURSOR -> readCursors(client, headers, baseParams, pagination, consumer);
            }
        }
    }

    private void readPageNumbers(HttpClient client, Map<String, String> headers, Map<String, String> baseParams,
                                 PaginationSpec pagination, Consumer<SourceBatch> consumer) {
        for (int i = 0; i < MAX_PAGES; i++) {
            Map<String, String> params = new LinkedHashMap<>(baseParams);
            params.put(pagination.pageParam(), String.valueOf(pagination.startPage() + i));
            params.put(pagination.sizeParam(), String.valueOf(pagination.pageSize()));
            Page page = fetchPage(client, headers, params);
            emit(page, consumer);
            if (page.size() < pagination.pageSize()) {
                return;
            }
        }
        throw new SourceException("Stopped after " + MAX_PAGES + " pages: the API never returned a short page");
    }

    private void readOffsets(HttpClient client, Map<String, String> headers, Map<String, String> baseParams,
                             PaginationSpec pagination, Consumer<SourceBatch> consumer) {
        long offset = 0;
        for (int i = 0; i < MAX_PAGES; i++) {
            Map<String, String> params = new LinkedHashMap<>(baseParams);
            params.put(pagination.offsetParam(), String.valueOf(offset));
            params.put(pagination.limitParam(), String.valueOf(pagination.pageSize()));
            Page page = fetchPage(client, headers, params);
            emit(page, consumer);
            if (page.size() < pagination.pageSize()) {
                return;
            }
            offset += page.size();
        }
        throw new SourceException("Stopped after " + MAX_PAGES + " pages: the API never returned a short page");
    }

    private void readCursors(HttpClient client, Map<String, String> headers, Map<String, String> baseParams,
                             PaginationSpec pagination, Consumer<SourceBatch> consumer) {
        String cursor = null;
        for (int i = 0; i < MAX_PAGES; i++) {
            Map<String, String> params = new LinkedHashMap<>(baseParams);
            if (cursor != null) {
                params.put(pagination.cursorParam(), cursor);
            }
            Page page = fetchPage(client, headers, params);
            emit(page, consumer);
            JsonNode next = page.body().at(pagination.nextCursorPath());
            if (next.isMissingNode() || next.isNull() || next.asText().isBlank()) {
                return;
            }
            if (next.asText().equals(cursor)) {
                throw new SourceException("The API returned the same cursor twice ('" + cursor + "'); stopping to avoid a loop");
            }
            cursor = next.asText();
        }
        throw new SourceException("Stopped after " + MAX_PAGES + " pages: the API kept returning a next cursor");
    }

    private static void emit(Page page, Consumer<SourceBatch> consumer) {
        SourceBatch batch = new SourceBatch(page.records(), page.rejected());
        if (!batch.isEmpty()) {
            consumer.accept(batch);
        }
    }

    private Page fetchPage(HttpClient client, Map<String, String> headers, Map<String, String> params) {
        URI uri = buildUri(params);
        String body = getWithRetry(client, headers, uri);
        JsonNode root;
        try {
            root = MAPPER.readTree(body);
        } catch (JsonProcessingException e) {
            throw new SourceException("GET " + uri + " returned a body that is not valid JSON", e);
        }
        JsonNode array = spec.recordsPath().isEmpty() ? root : root.at(spec.recordsPath());
        if (!array.isArray()) {
            throw new SourceException("GET " + uri + ": expected a JSON array at '" + spec.recordsPath() + "'");
        }
        List<Map<String, Object>> records = new ArrayList<>(array.size());
        List<RejectedRecord> rejected = new ArrayList<>();
        for (JsonNode element : array) {
            if (element.isObject()) {
                records.add(JsonValues.toMap(element));
            } else {
                Map<String, Object> payload = new LinkedHashMap<>();
                payload.put("value", JsonValues.toJava(element));
                rejected.add(new RejectedRecord(RejectedRecord.Stage.SOURCE, "record is not a JSON object", payload));
            }
        }
        return new Page(root, records, rejected);
    }

    private String getWithRetry(HttpClient client, Map<String, String> headers, URI uri) {
        RetrySpec retry = spec.retry();
        HttpRequest.Builder builder = HttpRequest.newBuilder(uri)
                .timeout(Duration.ofMillis(spec.requestTimeoutMs()))
                .header("Accept", "application/json")
                .GET();
        headers.forEach(builder::header);
        HttpRequest request = builder.build();

        for (int attempt = 1; ; attempt++) {
            Duration wait;
            try {
                HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
                int status = response.statusCode();
                if (status >= 200 && status < 300) {
                    return response.body();
                }
                if (!RETRYABLE_STATUS.contains(status) || attempt >= retry.maxAttempts()) {
                    throw new SourceException("GET " + uri + " failed with HTTP " + status + " after " + attempt
                            + " attempt(s): " + abbreviate(response.body()));
                }
                int currentAttempt = attempt;
                wait = retryAfter(response).orElseGet(() -> backoff(retry, currentAttempt));
                log.warn("GET {} returned HTTP {}; retrying in {} ms (attempt {}/{})",
                        uri, status, wait.toMillis(), attempt + 1, retry.maxAttempts());
            } catch (IOException e) {
                if (attempt >= retry.maxAttempts()) {
                    throw new SourceException("GET " + uri + " failed after " + attempt + " attempt(s): " + e, e);
                }
                wait = backoff(retry, attempt);
                log.warn("GET {} failed ({}); retrying in {} ms (attempt {}/{})",
                        uri, e.toString(), wait.toMillis(), attempt + 1, retry.maxAttempts());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new SourceException("Interrupted while calling " + uri, e);
            }
            try {
                sleeper.sleep(wait);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new SourceException("Interrupted while waiting to retry " + uri, e);
            }
        }
    }

    /** {@code initialBackoff * multiplier^(attempt - 1)}, capped at {@code maxBackoff}. */
    static Duration backoff(RetrySpec retry, int attempt) {
        double millis = retry.initialBackoffMs() * Math.pow(retry.multiplier(), attempt - 1);
        return Duration.ofMillis((long) Math.min(millis, retry.maxBackoffMs()));
    }

    private Optional<Duration> retryAfter(HttpResponse<?> response) {
        return response.headers().firstValue("Retry-After").flatMap(this::parseRetryAfter);
    }

    Optional<Duration> parseRetryAfter(String value) {
        String trimmed = value.trim();
        Duration duration;
        try {
            duration = Duration.ofSeconds(Long.parseLong(trimmed));
        } catch (NumberFormatException notSeconds) {
            try {
                ZonedDateTime date = ZonedDateTime.parse(trimmed, DateTimeFormatter.RFC_1123_DATE_TIME);
                duration = Duration.between(clock.instant(), date.toInstant());
            } catch (DateTimeParseException notADate) {
                return Optional.empty();
            }
        }
        if (duration.isNegative()) {
            duration = Duration.ZERO;
        }
        return Optional.of(duration.compareTo(MAX_RETRY_AFTER) > 0 ? MAX_RETRY_AFTER : duration);
    }

    private URI buildUri(Map<String, String> params) {
        if (params.isEmpty()) {
            return URI.create(spec.url());
        }
        String query = params.entrySet().stream()
                .map(e -> encode(e.getKey()) + "=" + encode(e.getValue()))
                .collect(Collectors.joining("&"));
        return URI.create(spec.url() + (spec.url().contains("?") ? "&" : "?") + query);
    }

    private Map<String, String> resolveHeaders() {
        Map<String, String> resolved = new LinkedHashMap<>();
        try {
            spec.headers().forEach((name, value) -> resolved.put(name, placeholderResolver.apply(value)));
        } catch (IllegalArgumentException e) {
            throw new SourceException("Could not resolve a header placeholder: " + e.getMessage(), e);
        }
        return resolved;
    }

    private static String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8);
    }

    private static String abbreviate(String body) {
        if (body == null) {
            return "";
        }
        return body.length() <= 200 ? body : body.substring(0, 200) + "...";
    }

    private record Page(JsonNode body, List<Map<String, Object>> records, List<RejectedRecord> rejected) {

        int size() {
            return records.size() + rejected.size();
        }
    }
}
