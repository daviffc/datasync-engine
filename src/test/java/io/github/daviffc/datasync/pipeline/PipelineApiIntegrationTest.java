package io.github.daviffc.datasync.pipeline;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.daviffc.datasync.AbstractIntegrationTest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;

import static org.assertj.core.api.Assertions.assertThat;

class PipelineApiIntegrationTest extends AbstractIntegrationTest {

    private static final String YAML_DEFINITION = """
            name: customers-api
            source:
              type: rest
              url: https://api.example.com/customers
              pagination:
                type: page
                pageSize: 50
            destination:
              type: postgres
              table: customers
              primaryKey: [id]
            sync:
              mode: incremental
              cursorField: updated_at
            """;

    private static final String JSON_DEFINITION = """
            {
              "name": "orders-db",
              "source": {
                "type": "postgres",
                "jdbcUrl": "jdbc:postgresql://source-db:5432/shop",
                "username": "reader",
                "passwordRef": "SOURCE_DB_PASSWORD",
                "table": "orders"
              },
              "destination": {"type": "postgres", "table": "orders", "primaryKey": ["id"]},
              "sync": {"mode": "full"}
            }
            """;

    @Autowired
    private ObjectMapper objectMapper;

    @Test
    void createsPipelineFromYamlAndReadsItBack() throws Exception {
        ResponseEntity<String> created = post(YAML_DEFINITION, "application/yaml");

        assertThat(created.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(created.getHeaders().getLocation()).hasToString("/api/pipelines/customers-api");
        JsonNode body = objectMapper.readTree(created.getBody());
        assertThat(body.path("id").asLong()).isPositive();
        assertThat(body.at("/definition/source/type").asText()).isEqualTo("rest");
        assertThat(body.at("/definition/source/pagination/pageSize").asInt()).isEqualTo(50);

        ResponseEntity<String> fetched = restTemplate.getForEntity("/api/pipelines/customers-api", String.class);

        assertThat(fetched.getStatusCode()).isEqualTo(HttpStatus.OK);
        JsonNode definition = objectMapper.readTree(fetched.getBody()).path("definition");
        assertThat(definition.at("/sync/mode").asText()).isEqualTo("INCREMENTAL");
        assertThat(definition.at("/sync/cursorField").asText()).isEqualTo("updated_at");
        assertThat(definition.at("/destination/primaryKey/0").asText()).isEqualTo("id");
    }

    @Test
    void createsPipelineFromJsonAndListsAllPipelinesByName() throws Exception {
        assertThat(post(JSON_DEFINITION, MediaType.APPLICATION_JSON_VALUE).getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(post(YAML_DEFINITION, "application/yaml").getStatusCode()).isEqualTo(HttpStatus.CREATED);

        ResponseEntity<String> list = restTemplate.getForEntity("/api/pipelines", String.class);

        JsonNode pipelines = objectMapper.readTree(list.getBody());
        assertThat(pipelines.size()).isEqualTo(2);
        assertThat(pipelines.get(0).path("name").asText()).isEqualTo("customers-api");
        assertThat(pipelines.get(1).path("name").asText()).isEqualTo("orders-db");
        assertThat(pipelines.get(1).at("/definition/source/passwordRef").asText()).isEqualTo("SOURCE_DB_PASSWORD");
    }

    @Test
    void definitionIsStoredAsJsonb() {
        post(YAML_DEFINITION, "application/yaml");

        String cursorField = jdbcTemplate.queryForObject(
                "select definition -> 'sync' ->> 'cursorField' from datasync.pipelines where name = 'customers-api'",
                String.class);

        assertThat(cursorField).isEqualTo("updated_at");
    }

    @Test
    void rejectsDuplicateNamesWithConflict() throws Exception {
        post(YAML_DEFINITION, "application/yaml");

        ResponseEntity<String> duplicate = post(YAML_DEFINITION, "application/yaml");

        assertThat(duplicate.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(objectMapper.readTree(duplicate.getBody()).path("detail").asText()).contains("customers-api");
    }

    @Test
    void returnsValidationErrorsAsProblemDetail() throws Exception {
        String invalid = YAML_DEFINITION.replace("  cursorField: updated_at\n", "");

        ResponseEntity<String> response = post(invalid, "application/yaml");

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        JsonNode problem = objectMapper.readTree(response.getBody());
        assertThat(problem.path("title").asText()).isEqualTo("Invalid pipeline definition");
        assertThat(problem.path("errors").get(0).asText()).contains("cursorField is required");
        assertThat(jdbcTemplate.queryForObject("select count(*) from datasync.pipelines", Integer.class)).isZero();
    }

    @Test
    void returnsNotFoundForUnknownPipeline() {
        ResponseEntity<String> response = restTemplate.getForEntity("/api/pipelines/missing", String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    }

    private ResponseEntity<String> post(String body, String contentType) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.parseMediaType(contentType));
        return restTemplate.exchange("/api/pipelines", HttpMethod.POST, new HttpEntity<>(body, headers), String.class);
    }
}
