package io.github.daviffc.datasync.pipeline.definition;

import io.github.daviffc.datasync.core.FieldType;
import jakarta.validation.Validation;
import jakarta.validation.ValidatorFactory;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static io.github.daviffc.datasync.pipeline.definition.PipelineDefinitionParser.Format.JSON;
import static io.github.daviffc.datasync.pipeline.definition.PipelineDefinitionParser.Format.YAML;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PipelineDefinitionParserTest {

    private static ValidatorFactory validatorFactory;
    private static PipelineDefinitionParser parser;

    @BeforeAll
    static void setUp() {
        validatorFactory = Validation.buildDefaultValidatorFactory();
        parser = new PipelineDefinitionParser(validatorFactory.getValidator());
    }

    @AfterAll
    static void tearDown() {
        validatorFactory.close();
    }

    static final String REST_PIPELINE = """
            name: customers-api
            description: Fictitious customers from a REST API
            source:
              type: rest
              url: https://api.example.com/customers
              recordsPath: /data
              pagination:
                type: cursor
                nextCursorPath: /next_cursor
            transforms:
              - type: rename
                from: fullName
                to: full_name
              - type: cast
                field: updated_at
                to: timestamp
              - type: filter
                field: status
                op: ne
                value: deleted
            destination:
              type: postgres
              table: customers
              primaryKey: [id]
            sync:
              mode: incremental
              cursorField: updated_at
            schedule:
              cron: "0 */15 * * * *"
            """;

    @Test
    void parsesYamlWithPolymorphicSourcesTransformsAndDestination() {
        PipelineDefinition definition = parser.parse(REST_PIPELINE, YAML);

        assertThat(definition.name()).isEqualTo("customers-api");
        assertThat(definition.source()).isInstanceOf(RestSourceSpec.class);
        RestSourceSpec source = (RestSourceSpec) definition.source();
        assertThat(source.pagination().type()).isEqualTo(PaginationType.CURSOR);
        assertThat(source.pagination().cursorParam()).isEqualTo("cursor");
        assertThat(definition.transforms()).hasSize(3);
        assertThat(definition.transforms().get(1)).isEqualTo(new TransformSpec.Cast("updated_at", FieldType.TIMESTAMP));
        assertThat(((TransformSpec.Filter) definition.transforms().get(2)).op()).isEqualTo(FilterOperator.NE);
        assertThat(definition.sync().mode()).isEqualTo(SyncMode.INCREMENTAL);
        assertThat(definition.schedule().cron()).isEqualTo("0 */15 * * * *");
    }

    @Test
    void appliesDefaults() {
        PipelineDefinition definition = parser.parse("""
                name: orders-csv
                source:
                  type: csv
                  path: /data/orders.csv
                destination:
                  type: postgres
                  table: orders
                  primaryKey: [order_id]
                sync:
                  mode: full
                """, YAML);

        CsvSourceSpec source = (CsvSourceSpec) definition.source();
        assertThat(source.delimiter()).isEqualTo(",");
        assertThat(source.batchSize()).isEqualTo(500);
        assertThat(source.inferenceSampleSize()).isEqualTo(1_000);
        PostgresDestinationSpec destination = (PostgresDestinationSpec) definition.destination();
        assertThat(destination.schema()).isEqualTo("public");
        assertThat(destination.batchSize()).isEqualTo(500);
        assertThat(definition.transforms()).isEmpty();
        assertThat(definition.schedule()).isNull();
    }

    @Test
    void storedJsonRoundTripsToAnEqualDefinition() {
        PipelineDefinition definition = parser.parse(REST_PIPELINE, YAML);

        String json = parser.toJson(definition);

        assertThat(json).doesNotContain("PresentForIncremental").doesNotContain("PresentForCursorPagination");
        assertThat(parser.fromStoredJson(json)).isEqualTo(definition);
        assertThat(parser.parse(json, JSON)).isEqualTo(definition);
    }

    @Test
    void rejectsUnknownProperties() {
        String typo = REST_PIPELINE.replace("cursorField: updated_at", "curosrField: updated_at");

        assertThatThrownBy(() -> parser.parse(typo, YAML))
                .isInstanceOf(InvalidPipelineDefinitionException.class)
                .satisfies(e -> assertThat(((InvalidPipelineDefinitionException) e).errors())
                        .singleElement().asString().contains("curosrField"));
    }

    @Test
    void rejectsUnknownSourceType() {
        String kafka = REST_PIPELINE.replace("type: rest", "type: kafka");

        assertThatThrownBy(() -> parser.parse(kafka, YAML))
                .isInstanceOf(InvalidPipelineDefinitionException.class)
                .hasMessageContaining("kafka");
    }

    @Test
    void incrementalModeRequiresCursorField() {
        String noCursor = REST_PIPELINE.replace("  cursorField: updated_at\n", "");

        assertThatThrownBy(() -> parser.parse(noCursor, YAML))
                .isInstanceOf(InvalidPipelineDefinitionException.class)
                .hasMessageContaining("cursorField is required when mode is INCREMENTAL");
    }

    @Test
    void cursorPaginationRequiresNextCursorPath() {
        String noNextCursor = REST_PIPELINE.replace("    nextCursorPath: /next_cursor\n", "");

        assertThatThrownBy(() -> parser.parse(noNextCursor, YAML))
                .isInstanceOf(InvalidPipelineDefinitionException.class)
                .hasMessageContaining("nextCursorPath");
    }

    @Test
    void reportsEveryViolationWithItsPath() {
        String invalid = """
                name: Bad Name
                source:
                  type: postgres
                  jdbcUrl: mysql://nope
                  username: reader
                  table: "orders; drop table x"
                destination:
                  type: postgres
                  table: orders
                  primaryKey: []
                sync:
                  mode: full
                schedule:
                  cron: every minute
                """;

        assertThatThrownBy(() -> parser.parse(invalid, YAML))
                .isInstanceOf(InvalidPipelineDefinitionException.class)
                .satisfies(e -> assertThat(((InvalidPipelineDefinitionException) e).errors())
                        .anyMatch(error -> error.startsWith("name:"))
                        .anyMatch(error -> error.startsWith("source.jdbcUrl:"))
                        .anyMatch(error -> error.startsWith("source.table:"))
                        .anyMatch(error -> error.startsWith("destination.primaryKey:"))
                        .anyMatch(error -> error.startsWith("schedule.cron:")));
    }

    @Test
    void filterRequiresValueUnlessNullCheck() {
        String base = """
                name: filtered
                source:
                  type: csv
                  path: /data/x.csv
                transforms:
                  - type: filter
                    field: status
                    op: %s
                destination:
                  type: postgres
                  table: x
                  primaryKey: [id]
                sync:
                  mode: full
                """;

        assertThatThrownBy(() -> parser.parse(base.formatted("eq"), YAML))
                .hasMessageContaining("value is required for this operator");
        assertThat(parser.parse(base.formatted("not_null"), YAML).transforms()).hasSize(1);
    }

    @Test
    void rejectsEmptyContent() {
        assertThatThrownBy(() -> parser.parse("  ", YAML))
                .isInstanceOf(InvalidPipelineDefinitionException.class)
                .hasMessageContaining("empty");
    }
}
