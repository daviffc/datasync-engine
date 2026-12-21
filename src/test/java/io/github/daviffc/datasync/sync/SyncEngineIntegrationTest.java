package io.github.daviffc.datasync.sync;

import io.github.daviffc.datasync.AbstractIntegrationTest;
import io.github.daviffc.datasync.deadletter.DeadLetterRepository;
import io.github.daviffc.datasync.destination.PostgresDestination;
import io.github.daviffc.datasync.pipeline.Pipeline;
import io.github.daviffc.datasync.pipeline.PipelineService;
import io.github.daviffc.datasync.pipeline.definition.PipelineDefinitionParser;
import io.github.daviffc.datasync.source.SourceException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.jdbc.JdbcConnectionDetails;
import org.springframework.core.env.Environment;
import org.springframework.transaction.support.TransactionTemplate;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SyncEngineIntegrationTest extends AbstractIntegrationTest {

    @Autowired
    private PipelineService pipelines;
    @Autowired
    private PostgresDestination destination;
    @Autowired
    private DeadLetterRepository deadLetters;
    @Autowired
    private SyncStateRepository syncState;
    @Autowired
    private TransactionTemplate transactionTemplate;
    @Autowired
    private JdbcConnectionDetails database;
    @Autowired
    private Environment environment;

    @TempDir
    Path dir;

    private FaultInjectingSourceFactory sources;
    private SyncEngine engine;

    @BeforeEach
    void setUp() {
        sources = new FaultInjectingSourceFactory(environment, database.getPassword());
        engine = new SyncEngine(sources, destination, deadLetters, syncState, transactionTemplate);
        jdbcTemplate.execute("drop schema if exists analytics cascade");
        jdbcTemplate.execute("drop schema if exists shop cascade");
        jdbcTemplate.execute("create schema shop");
        jdbcTemplate.execute("""
                create table shop.orders (
                    id          integer primary key,
                    customer    text not null,
                    total       numeric(10, 2) not null,
                    updated_at  timestamptz
                )
                """);
        for (int id = 1; id <= 10; id++) {
            jdbcTemplate.update("insert into shop.orders values (?, ?, ?, '2026-03-01T00:00:00Z'::timestamptz + make_interval(hours => ?))",
                    id, "Fictitious customer " + id, 10 * id, id);
        }
    }

    @Test
    void firstIncrementalRunLoadsEverythingAndStoresTheWatermark() {
        Pipeline pipeline = postgresPipeline("incremental", 3, "");

        SyncResult result = engine.sync(pipeline, null);

        assertThat(result.rowsRead()).isEqualTo(10);
        assertThat(result.rowsLoaded()).isEqualTo(10);
        assertThat(result.watermark()).isEqualTo("2026-03-01T10:00Z");
        assertThat(syncState.find("shop-orders")).get().extracting(SyncState::watermark).isEqualTo("2026-03-01T10:00Z");
        assertThat(destinationCount()).isEqualTo(10);
    }

    @Test
    void nextRunOnlyReadsFromTheWatermarkAndIsIdempotent() {
        Pipeline pipeline = postgresPipeline("incremental", 3, "");
        engine.sync(pipeline, null);

        SyncResult second = engine.sync(pipeline, null);

        assertThat(second.rowsRead()).isEqualTo(1);
        assertThat(second.rowsLoaded()).isEqualTo(1);
        assertThat(second.watermark()).isEqualTo("2026-03-01T10:00Z");
        assertThat(destinationCount()).isEqualTo(10);
    }

    @Test
    void picksUpUpdatedAndNewRows() {
        Pipeline pipeline = postgresPipeline("incremental", 3, "");
        engine.sync(pipeline, null);
        jdbcTemplate.update("update shop.orders set customer = 'Renamed customer', updated_at = '2026-03-02T00:00:00Z' where id = 3");
        jdbcTemplate.update("insert into shop.orders values (11, 'New customer', 110, '2026-03-01T11:00:00Z')");

        SyncResult result = engine.sync(pipeline, null);

        assertThat(result.rowsRead()).isEqualTo(3);
        assertThat(result.watermark()).isEqualTo("2026-03-02T00:00Z");
        assertThat(destinationCount()).isEqualTo(11);
        assertThat(jdbcTemplate.queryForObject("select customer from analytics.orders where id = 3", String.class))
                .isEqualTo("Renamed customer");
    }

    @Test
    void orderedSourceResumesFromTheLastCommittedBatchAfterAFailure() {
        Pipeline pipeline = postgresPipeline("incremental", 3, "");
        sources.failBeforeBatch(3);

        assertThatThrownBy(() -> engine.sync(pipeline, null))
                .isInstanceOf(SourceException.class)
                .hasMessageContaining("simulated failure");

        assertThat(destinationCount()).isEqualTo(6);
        assertThat(syncState.find("shop-orders")).get().extracting(SyncState::watermark).isEqualTo("2026-03-01T06:00Z");

        sources.healthy();
        SyncResult resumed = engine.sync(pipeline, null);

        assertThat(resumed.rowsRead()).isEqualTo(5);
        assertThat(resumed.watermark()).isEqualTo("2026-03-01T10:00Z");
        assertThat(destinationCount()).isEqualTo(10);
        assertThat(jdbcTemplate.queryForObject("select count(distinct id) from analytics.orders", Integer.class)).isEqualTo(10);
    }

    @Test
    void unorderedSourceCommitsTheWatermarkOnlyAtTheEnd() throws IOException {
        Path file = dir.resolve("orders.csv");
        Files.writeString(file, """
                id,customer,updated_at
                1,Fictitious A,2026-03-01T01:00:00Z
                5,Fictitious E,2026-03-01T05:00:00Z
                2,Fictitious B,2026-03-01T02:00:00Z
                4,Fictitious D,2026-03-01T04:00:00Z
                3,Fictitious C,2026-03-01T03:00:00Z
                """);
        Pipeline pipeline = pipelines.create("""
                name: orders-csv
                source: {type: csv, path: "%s", batchSize: 2}
                destination: {type: postgres, schema: analytics, table: csv_orders, primaryKey: [id]}
                sync: {mode: incremental, cursorField: updated_at}
                """.formatted(file), PipelineDefinitionParser.Format.YAML);
        sources.failBeforeBatch(2);

        assertThatThrownBy(() -> engine.sync(pipeline, null)).isInstanceOf(SourceException.class);

        assertThat(jdbcTemplate.queryForObject("select count(*) from analytics.csv_orders", Integer.class)).isEqualTo(2);
        assertThat(syncState.find("orders-csv")).isEmpty();

        sources.healthy();
        SyncResult recovered = engine.sync(pipeline, null);

        assertThat(recovered.rowsLoaded()).isEqualTo(5);
        assertThat(recovered.watermark()).isEqualTo("2026-03-01T05:00Z");
        assertThat(jdbcTemplate.queryForObject("select count(*) from analytics.csv_orders", Integer.class)).isEqualTo(5);

        SyncResult nothingNew = engine.sync(pipeline, null);

        assertThat(nothingNew.rowsRead()).isEqualTo(5);
        assertThat(nothingNew.rowsSkipped()).isEqualTo(4);
        assertThat(nothingNew.rowsLoaded()).isEqualTo(1);
    }

    @Test
    void fullSyncIsIdempotentAndKeepsNoWatermark() {
        Pipeline pipeline = postgresPipeline("full", 4, "");

        SyncResult first = engine.sync(pipeline, null);
        SyncResult second = engine.sync(pipeline, null);

        assertThat(first.rowsLoaded()).isEqualTo(10);
        assertThat(second.rowsLoaded()).isEqualTo(10);
        assertThat(second.watermark()).isNull();
        assertThat(destinationCount()).isEqualTo(10);
        assertThat(syncState.find("shop-orders")).isEmpty();
    }

    @Test
    void changingTheCursorFieldIgnoresTheOldWatermark() {
        Pipeline pipeline = postgresPipeline("incremental", 100, "");
        syncState.save("shop-orders", "id", "9");

        SyncResult result = engine.sync(pipeline, null);

        assertThat(result.rowsRead()).isEqualTo(10);
        assertThat(syncState.find("shop-orders")).get().extracting(SyncState::cursorField).isEqualTo("updated_at");
    }

    @Test
    void routesRejectsToTheDeadLetterTableWithTheRunAndCountsFilteredRows() {
        jdbcTemplate.update("insert into shop.orders values (12, 'No cursor', 1, null)");
        Pipeline pipeline = postgresPipeline("incremental", 100, """
                transforms:
                  - {type: filter, field: total, op: gte, value: 30}
                  - {type: derive, field: label, template: "${customer} (${id})"}
                """);

        SyncResult result = engine.sync(pipeline, 42L);

        assertThat(result.rowsRead()).isEqualTo(11);
        assertThat(result.rowsFiltered()).isEqualTo(2);
        assertThat(result.rowsRejected()).isEqualTo(1);
        assertThat(result.rowsLoaded()).isEqualTo(8);
        Map<String, Object> deadLetter = jdbcTemplate.queryForMap("select run_id, stage, reason from datasync.dead_letters");
        assertThat(deadLetter).containsEntry("run_id", 42L)
                .containsEntry("stage", "SOURCE")
                .containsEntry("reason", "cursor field 'updated_at' is missing or null");
        assertThat(jdbcTemplate.queryForObject("select label from analytics.orders where id = 3", String.class))
                .isEqualTo("Fictitious customer 3 (3)");
    }

    private Pipeline postgresPipeline(String mode, int batchSize, String transforms) {
        String cursor = mode.equals("incremental") ? "\n  cursorField: updated_at" : "";
        return pipelines.create("""
                name: shop-orders
                source:
                  type: postgres
                  jdbcUrl: "%s"
                  username: "%s"
                  passwordRef: SHOP_DB_PASSWORD
                  schema: shop
                  table: orders
                  batchSize: %d
                %sdestination:
                  type: postgres
                  schema: analytics
                  table: orders
                  primaryKey: [id]
                sync:
                  mode: %s%s
                """.formatted(database.getJdbcUrl(), database.getUsername(), batchSize, transforms, mode, cursor),
                PipelineDefinitionParser.Format.YAML);
    }

    private int destinationCount() {
        Integer count = jdbcTemplate.queryForObject("select count(*) from analytics.orders", Integer.class);
        return count == null ? 0 : count;
    }
}
