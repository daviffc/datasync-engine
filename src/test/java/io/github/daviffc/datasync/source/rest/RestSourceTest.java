package io.github.daviffc.datasync.source.rest;

import com.github.tomakehurst.wiremock.junit5.WireMockExtension;
import com.github.tomakehurst.wiremock.stubbing.Scenario;
import io.github.daviffc.datasync.core.RejectedRecord;
import io.github.daviffc.datasync.pipeline.definition.PaginationSpec;
import io.github.daviffc.datasync.pipeline.definition.PaginationType;
import io.github.daviffc.datasync.pipeline.definition.RestSourceSpec;
import io.github.daviffc.datasync.pipeline.definition.RetrySpec;
import io.github.daviffc.datasync.source.ReadRequest;
import io.github.daviffc.datasync.source.SourceBatch;
import io.github.daviffc.datasync.source.SourceException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.UnaryOperator;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.absent;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.getRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.okJson;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RestSourceTest {

    @RegisterExtension
    static WireMockExtension api = WireMockExtension.newInstance()
            .options(wireMockConfig().dynamicPort())
            .build();

    private static final Instant NOW = Instant.parse("2026-01-10T12:00:00Z");
    private static final RetrySpec FAST_RETRY = new RetrySpec(3, 100, 1_000, 2.0);

    private final List<Duration> sleeps = new ArrayList<>();

    @Test
    void readsSingleResponseWithoutPagination() {
        api.stubFor(get(urlPathEqualTo("/customers"))
                .willReturn(okJson("[{\"id\": 1, \"name\": \"Ana (fictitious)\"}, {\"id\": 2, \"name\": \"Bruno (fictitious)\"}]")));

        List<SourceBatch> batches = read(spec("/customers", PaginationSpec.none()), ReadRequest.full());

        assertThat(batches).hasSize(1);
        assertThat(batches.get(0).records()).extracting(r -> r.get("id")).containsExactly(1L, 2L);
    }

    @Test
    void walksPageNumbersUntilAShortPage() {
        api.stubFor(get(urlPathEqualTo("/customers")).withQueryParam("page", equalTo("1")).withQueryParam("size", equalTo("2"))
                .willReturn(okJson("{\"data\": [{\"id\": 1}, {\"id\": 2}]}")));
        api.stubFor(get(urlPathEqualTo("/customers")).withQueryParam("page", equalTo("2"))
                .willReturn(okJson("{\"data\": [{\"id\": 3}, {\"id\": 4}]}")));
        api.stubFor(get(urlPathEqualTo("/customers")).withQueryParam("page", equalTo("3"))
                .willReturn(okJson("{\"data\": [{\"id\": 5}]}")));

        List<SourceBatch> batches = read(spec("/customers", "/data", pagination(PaginationType.PAGE, 2, null)), ReadRequest.full());

        assertThat(batches).hasSize(3);
        assertThat(ids(batches)).containsExactly(1L, 2L, 3L, 4L, 5L);
        api.verify(3, getRequestedFor(urlPathEqualTo("/customers")));
    }

    @Test
    void stopsWithAnEmptyPageWhenTheLastPageIsFull() {
        api.stubFor(get(urlPathEqualTo("/customers")).withQueryParam("page", equalTo("1"))
                .willReturn(okJson("{\"data\": [{\"id\": 1}, {\"id\": 2}]}")));
        api.stubFor(get(urlPathEqualTo("/customers")).withQueryParam("page", equalTo("2"))
                .willReturn(okJson("{\"data\": []}")));

        List<SourceBatch> batches = read(spec("/customers", "/data", pagination(PaginationType.PAGE, 2, null)), ReadRequest.full());

        assertThat(batches).hasSize(1);
        assertThat(ids(batches)).containsExactly(1L, 2L);
    }

    @Test
    void walksOffsetsUsingTheNumberOfRecordsReceived() {
        api.stubFor(get(urlPathEqualTo("/orders")).withQueryParam("offset", equalTo("0")).withQueryParam("limit", equalTo("2"))
                .willReturn(okJson("[{\"id\": 10}, {\"id\": 11}]")));
        api.stubFor(get(urlPathEqualTo("/orders")).withQueryParam("offset", equalTo("2"))
                .willReturn(okJson("[{\"id\": 12}]")));

        List<SourceBatch> batches = read(spec("/orders", pagination(PaginationType.OFFSET, 2, null)), ReadRequest.full());

        assertThat(ids(batches)).containsExactly(10L, 11L, 12L);
    }

    @Test
    void followsNextCursorUntilItIsNull() {
        api.stubFor(get(urlPathEqualTo("/events")).withQueryParam("cursor", absent())
                .willReturn(okJson("{\"items\": [{\"id\": 1}], \"meta\": {\"next\": \"abc\"}}")));
        api.stubFor(get(urlPathEqualTo("/events")).withQueryParam("cursor", equalTo("abc"))
                .willReturn(okJson("{\"items\": [{\"id\": 2}], \"meta\": {\"next\": \"def\"}}")));
        api.stubFor(get(urlPathEqualTo("/events")).withQueryParam("cursor", equalTo("def"))
                .willReturn(okJson("{\"items\": [{\"id\": 3}], \"meta\": {\"next\": null}}")));

        List<SourceBatch> batches = read(spec("/events", "/items", pagination(PaginationType.CURSOR, 100, "/meta/next")), ReadRequest.full());

        assertThat(ids(batches)).containsExactly(1L, 2L, 3L);
    }

    @Test
    void stopsWhenTheApiRepeatsACursor() {
        api.stubFor(get(urlPathEqualTo("/events")).withQueryParam("cursor", absent())
                .willReturn(okJson("{\"items\": [{\"id\": 1}], \"next\": \"same\"}")));
        api.stubFor(get(urlPathEqualTo("/events")).withQueryParam("cursor", equalTo("same"))
                .willReturn(okJson("{\"items\": [{\"id\": 2}], \"next\": \"same\"}")));

        assertThatThrownBy(() -> read(spec("/events", "/items", pagination(PaginationType.CURSOR, 100, "/next")), ReadRequest.full()))
                .isInstanceOf(SourceException.class)
                .hasMessageContaining("same cursor twice");
    }

    @Test
    void sendsTheWatermarkInTheIncrementalParameterAndFixedQueryParams() {
        api.stubFor(get(urlPathEqualTo("/customers"))
                .withQueryParam("updated_since", equalTo("2026-01-01T00:00:00Z"))
                .withQueryParam("status", equalTo("active"))
                .willReturn(okJson("[{\"id\": 7}]")));
        RestSourceSpec spec = new RestSourceSpec(api.baseUrl() + "/customers", Map.of(), Map.of("status", "active"), "",
                PaginationSpec.none(), "updated_since", 1_000, 2_000, FAST_RETRY);

        List<SourceBatch> batches = read(spec, new ReadRequest("updated_at", "2026-01-01T00:00:00Z"));

        assertThat(ids(batches)).containsExactly(7L);
    }

    @Test
    void resolvesPlaceholdersInHeaders() {
        api.stubFor(get(urlPathEqualTo("/secure")).withHeader("Authorization", equalTo("Bearer test-token"))
                .willReturn(okJson("[{\"id\": 1}]")));
        RestSourceSpec spec = new RestSourceSpec(api.baseUrl() + "/secure", Map.of("Authorization", "Bearer ${API_TOKEN}"),
                Map.of(), "", PaginationSpec.none(), null, 1_000, 2_000, FAST_RETRY);
        UnaryOperator<String> resolver = value -> value.replace("${API_TOKEN}", "test-token");

        List<SourceBatch> batches = new ArrayList<>();
        new RestSource(spec, sleeps::add, Clock.fixed(NOW, ZoneOffset.UTC), resolver).read(ReadRequest.full(), batches::add);

        assertThat(ids(batches)).containsExactly(1L);
    }

    @Test
    void convertsJsonTypesAndRejectsNonObjectElements() {
        api.stubFor(get(urlPathEqualTo("/mixed")).willReturn(okJson("""
                [{"id": 1, "price": 19.90, "active": true, "tags": ["a"], "address": {"city": "Joinville"}, "note": null},
                 "not an object"]
                """)));

        SourceBatch batch = read(spec("/mixed", PaginationSpec.none()), ReadRequest.full()).get(0);

        Map<String, Object> record = batch.records().get(0);
        assertThat((BigDecimal) record.get("price")).isEqualByComparingTo("19.90");
        assertThat(record.get("active")).isEqualTo(true);
        assertThat(record.get("tags")).isEqualTo(List.of("a"));
        assertThat(record.get("address")).isEqualTo(Map.of("city", "Joinville"));
        assertThat(record).containsEntry("note", null);
        assertThat(batch.rejected()).singleElement().satisfies(rejected -> {
            assertThat(rejected.stage()).isEqualTo(RejectedRecord.Stage.SOURCE);
            assertThat(rejected.payload()).containsEntry("value", "not an object");
        });
    }

    @Test
    void retriesServerErrorsWithExponentialBackoff() {
        api.stubFor(get(urlPathEqualTo("/flaky")).inScenario("flaky").whenScenarioStateIs(Scenario.STARTED)
                .willReturn(aResponse().withStatus(503)).willSetStateTo("second"));
        api.stubFor(get(urlPathEqualTo("/flaky")).inScenario("flaky").whenScenarioStateIs("second")
                .willReturn(aResponse().withStatus(502)).willSetStateTo("healthy"));
        api.stubFor(get(urlPathEqualTo("/flaky")).inScenario("flaky").whenScenarioStateIs("healthy")
                .willReturn(okJson("[{\"id\": 1}]")));

        List<SourceBatch> batches = read(spec("/flaky", PaginationSpec.none()), ReadRequest.full());

        assertThat(ids(batches)).containsExactly(1L);
        assertThat(sleeps).containsExactly(Duration.ofMillis(100), Duration.ofMillis(200));
        api.verify(3, getRequestedFor(urlPathEqualTo("/flaky")));
    }

    @Test
    void honoursRetryAfterSecondsOn429() {
        api.stubFor(get(urlPathEqualTo("/limited")).inScenario("limited").whenScenarioStateIs(Scenario.STARTED)
                .willReturn(aResponse().withStatus(429).withHeader("Retry-After", "7")).willSetStateTo("ok"));
        api.stubFor(get(urlPathEqualTo("/limited")).inScenario("limited").whenScenarioStateIs("ok")
                .willReturn(okJson("[{\"id\": 1}]")));

        read(spec("/limited", PaginationSpec.none()), ReadRequest.full());

        assertThat(sleeps).containsExactly(Duration.ofSeconds(7));
    }

    @Test
    void honoursRetryAfterHttpDate() {
        api.stubFor(get(urlPathEqualTo("/limited")).inScenario("date").whenScenarioStateIs(Scenario.STARTED)
                .willReturn(aResponse().withStatus(429).withHeader("Retry-After", "Sat, 10 Jan 2026 12:00:30 GMT"))
                .willSetStateTo("ok"));
        api.stubFor(get(urlPathEqualTo("/limited")).inScenario("date").whenScenarioStateIs("ok")
                .willReturn(okJson("[]")));

        read(spec("/limited", PaginationSpec.none()), ReadRequest.full());

        assertThat(sleeps).containsExactly(Duration.ofSeconds(30));
    }

    @Test
    void givesUpAfterMaxAttempts() {
        api.stubFor(get(urlPathEqualTo("/down")).willReturn(aResponse().withStatus(500).withBody("boom")));

        assertThatThrownBy(() -> read(spec("/down", PaginationSpec.none()), ReadRequest.full()))
                .isInstanceOf(SourceException.class)
                .hasMessageContaining("HTTP 500")
                .hasMessageContaining("3 attempt(s)");
        api.verify(3, getRequestedFor(urlPathEqualTo("/down")));
        assertThat(sleeps).containsExactly(Duration.ofMillis(100), Duration.ofMillis(200));
    }

    @Test
    void doesNotRetryClientErrors() {
        api.stubFor(get(urlPathEqualTo("/missing")).willReturn(aResponse().withStatus(404)));

        assertThatThrownBy(() -> read(spec("/missing", PaginationSpec.none()), ReadRequest.full()))
                .isInstanceOf(SourceException.class)
                .hasMessageContaining("HTTP 404");
        api.verify(1, getRequestedFor(urlPathEqualTo("/missing")));
        assertThat(sleeps).isEmpty();
    }

    @Test
    void retriesRequestTimeouts() {
        api.stubFor(get(urlPathEqualTo("/slow")).inScenario("slow").whenScenarioStateIs(Scenario.STARTED)
                .willReturn(okJson("[{\"id\": 1}]").withFixedDelay(1_500)).willSetStateTo("fast"));
        api.stubFor(get(urlPathEqualTo("/slow")).inScenario("slow").whenScenarioStateIs("fast")
                .willReturn(okJson("[{\"id\": 2}]")));
        RestSourceSpec spec = new RestSourceSpec(api.baseUrl() + "/slow", Map.of(), Map.of(), "",
                PaginationSpec.none(), null, 1_000, 300, FAST_RETRY);

        List<SourceBatch> batches = read(spec, ReadRequest.full());

        assertThat(ids(batches)).containsExactly(2L);
        assertThat(sleeps).containsExactly(Duration.ofMillis(100));
    }

    @Test
    void failsOnInvalidJsonWithoutRetrying() {
        api.stubFor(get(urlPathEqualTo("/broken")).willReturn(aResponse().withStatus(200).withBody("<html>")));

        assertThatThrownBy(() -> read(spec("/broken", PaginationSpec.none()), ReadRequest.full()))
                .isInstanceOf(SourceException.class)
                .hasMessageContaining("not valid JSON");
        api.verify(1, getRequestedFor(urlPathEqualTo("/broken")));
    }

    @Test
    void failsWhenRecordsPathIsNotAnArray() {
        api.stubFor(get(urlPathEqualTo("/object")).willReturn(okJson("{\"data\": {\"id\": 1}}")));

        assertThatThrownBy(() -> read(spec("/object", "/data", PaginationSpec.none()), ReadRequest.full()))
                .isInstanceOf(SourceException.class)
                .hasMessageContaining("expected a JSON array at '/data'");
    }

    @Test
    void backoffIsCappedAtMaxBackoff() {
        RetrySpec retry = new RetrySpec(10, 500, 3_000, 3.0);

        assertThat(RestSource.backoff(retry, 1)).isEqualTo(Duration.ofMillis(500));
        assertThat(RestSource.backoff(retry, 2)).isEqualTo(Duration.ofMillis(1_500));
        assertThat(RestSource.backoff(retry, 3)).isEqualTo(Duration.ofMillis(3_000));
        assertThat(RestSource.backoff(retry, 8)).isEqualTo(Duration.ofMillis(3_000));
    }

    @Test
    void retryAfterIsCappedAndNeverNegative() {
        RestSource source = new RestSource(spec("/x", PaginationSpec.none()), sleeps::add,
                Clock.fixed(NOW, ZoneOffset.UTC), UnaryOperator.identity());

        assertThat(source.parseRetryAfter("86400")).contains(RestSource.MAX_RETRY_AFTER);
        assertThat(source.parseRetryAfter("Sat, 10 Jan 2026 11:00:00 GMT")).contains(Duration.ZERO);
        assertThat(source.parseRetryAfter("soon")).isEmpty();
    }

    private List<SourceBatch> read(RestSourceSpec spec, ReadRequest request) {
        List<SourceBatch> batches = new ArrayList<>();
        new RestSource(spec, sleeps::add, Clock.fixed(NOW, ZoneOffset.UTC), UnaryOperator.identity())
                .read(request, batches::add);
        return batches;
    }

    private RestSourceSpec spec(String path, PaginationSpec pagination) {
        return spec(path, "", pagination);
    }

    private RestSourceSpec spec(String path, String recordsPath, PaginationSpec pagination) {
        return new RestSourceSpec(api.baseUrl() + path, Map.of(), Map.of(), recordsPath, pagination, null,
                1_000, 2_000, FAST_RETRY);
    }

    private static PaginationSpec pagination(PaginationType type, int pageSize, String nextCursorPath) {
        return new PaginationSpec(type, pageSize, null, null, null, null, null, null, nextCursorPath);
    }

    private static List<Object> ids(List<SourceBatch> batches) {
        return batches.stream().flatMap(b -> b.records().stream()).map(r -> r.get("id")).toList();
    }
}
