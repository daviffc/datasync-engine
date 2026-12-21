package io.github.daviffc.datasync.deadletter;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.daviffc.datasync.AbstractIntegrationTest;
import io.github.daviffc.datasync.core.RejectedRecord;
import io.github.daviffc.datasync.pipeline.PipelineService;
import io.github.daviffc.datasync.pipeline.definition.PipelineDefinitionParser;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class DeadLetterIntegrationTest extends AbstractIntegrationTest {

    @Autowired
    private DeadLetterRepository repository;

    @Autowired
    private PipelineService pipelines;

    @Autowired
    private ObjectMapper objectMapper;

    @Test
    void storesRejectedRecordsWithReasonAndJsonPayloadAndServesThemNewestFirst() throws Exception {
        pipelines.create("""
                name: orders-csv
                source: {type: csv, path: /tmp/orders.csv}
                destination: {type: postgres, table: orders, primaryKey: [id]}
                sync: {mode: full}
                """, PipelineDefinitionParser.Format.YAML);
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("id", 7L);
        payload.put("seen_at", OffsetDateTime.of(2026, 3, 1, 10, 0, 0, 0, ZoneOffset.UTC));
        repository.saveAll("orders-csv", null, List.of(
                new RejectedRecord(RejectedRecord.Stage.SOURCE, "row 3: column 'amount': cannot convert 'abc' to LONG", Map.of("row", 3L)),
                new RejectedRecord(RejectedRecord.Stage.LOAD, "primary key column 'id' is null or missing", payload)));

        ResponseEntity<String> response = restTemplate.getForEntity("/api/pipelines/orders-csv/dead-letters", String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        JsonNode body = objectMapper.readTree(response.getBody());
        assertThat(body.size()).isEqualTo(2);
        assertThat(body.get(0).path("stage").asText()).isEqualTo("LOAD");
        assertThat(body.get(0).at("/payload/seen_at").asText()).isEqualTo("2026-03-01T10:00:00Z");
        assertThat(body.get(1).path("reason").asText()).contains("cannot convert 'abc'");
        assertThat(body.get(1).at("/payload/row").asLong()).isEqualTo(3L);
    }

    @Test
    void returnsNotFoundForUnknownPipeline() {
        assertThat(restTemplate.getForEntity("/api/pipelines/nope/dead-letters", String.class).getStatusCode())
                .isEqualTo(HttpStatus.NOT_FOUND);
    }
}
