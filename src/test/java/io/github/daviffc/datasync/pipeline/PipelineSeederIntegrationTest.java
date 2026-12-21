package io.github.daviffc.datasync.pipeline;

import io.github.daviffc.datasync.AbstractIntegrationTest;
import io.github.daviffc.datasync.pipeline.definition.InvalidPipelineDefinitionException;
import io.github.daviffc.datasync.run.RunRepository;
import io.github.daviffc.datasync.run.RunService;
import io.github.daviffc.datasync.run.RunStatus;
import io.github.daviffc.datasync.run.RunTrigger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

class PipelineSeederIntegrationTest extends AbstractIntegrationTest {

    @Autowired
    private PipelineService pipelines;
    @Autowired
    private RunService runService;
    @Autowired
    private RunRepository runs;

    @TempDir
    Path dir;

    @Test
    void createsPipelinesFromYamlAndJsonFilesAndSkipsOtherFiles() throws IOException {
        Files.writeString(dir.resolve("a-orders.yml"), definition("orders"));
        Files.writeString(dir.resolve("b-events.json"), """
                {"name": "events", "source": {"type": "csv", "path": "/tmp/events.csv"},
                 "destination": {"type": "postgres", "table": "events", "primaryKey": ["id"]},
                 "sync": {"mode": "full"}}
                """);
        Files.writeString(dir.resolve("notes.txt"), "not a pipeline");

        new PipelineSeeder(pipelines, runService, dir.toString(), false).run(null);

        assertThat(pipelines.list()).extracting(Pipeline::name).containsExactly("events", "orders");
        assertThat(jdbcTemplate.queryForObject("select count(*) from datasync.runs", Integer.class)).isZero();
    }

    @Test
    void keepsExistingPipelinesOnRestart() throws IOException {
        Files.writeString(dir.resolve("orders.yml"), definition("orders"));
        PipelineSeeder seeder = new PipelineSeeder(pipelines, runService, dir.toString(), false);
        seeder.run(null);
        long id = pipelines.get("orders").id();

        seeder.run(null);

        assertThat(pipelines.list()).hasSize(1);
        assertThat(pipelines.get("orders").id()).isEqualTo(id);
    }

    @Test
    void startsAFirstRunWhenRunOnSeedIsEnabled() throws IOException {
        Path csv = dir.resolve("orders.csv");
        Files.writeString(csv, "id,total\n1,10\n2,20\n");
        Path seeds = Files.createDirectory(dir.resolve("seeds"));
        Files.writeString(seeds.resolve("orders.yml"), definition("orders").replace("/tmp/orders.csv", csv.toString()));

        new PipelineSeeder(pipelines, runService, seeds.toString(), true).run(null);

        await().atMost(Duration.ofSeconds(20)).until(() -> runs.findByPipeline("orders", 1).stream()
                .anyMatch(run -> run.trigger() == RunTrigger.MANUAL && run.status() == RunStatus.SUCCEEDED));
        assertThat(runs.findByPipeline("orders", 1).get(0).rowsLoaded()).isEqualTo(2);
    }

    @Test
    void invalidSeedStopsTheStartup() throws IOException {
        Files.writeString(dir.resolve("broken.yml"), "name: broken\nsource: {type: kafka}\n");

        assertThatThrownBy(() -> new PipelineSeeder(pipelines, runService, dir.toString(), false).run(null))
                .isInstanceOf(InvalidPipelineDefinitionException.class);
    }

    @Test
    void missingDirectoryIsIgnored() {
        new PipelineSeeder(pipelines, runService, dir.resolve("absent").toString(), false).run(null);

        assertThat(pipelines.list()).isEmpty();
    }

    private static String definition(String name) {
        return """
                name: %s
                source: {type: csv, path: /tmp/orders.csv}
                destination: {type: postgres, schema: seeded, table: %s, primaryKey: [id]}
                sync: {mode: full}
                """.formatted(name, name);
    }
}
