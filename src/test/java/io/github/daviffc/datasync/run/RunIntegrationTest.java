package io.github.daviffc.datasync.run;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.daviffc.datasync.AbstractIntegrationTest;
import io.github.daviffc.datasync.pipeline.PipelineService;
import io.github.daviffc.datasync.pipeline.definition.PipelineDefinitionParser;
import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

class RunIntegrationTest extends AbstractIntegrationTest {

    @Autowired
    private PipelineService pipelines;
    @Autowired
    private RunRepository runRepository;
    @Autowired
    private RunRecovery recovery;
    @Autowired
    private PipelineScheduler scheduler;
    @Autowired
    private MeterRegistry meterRegistry;
    @Autowired
    private ObjectMapper objectMapper;

    @TempDir
    Path dir;

    private Path csv;

    @BeforeEach
    void setUp() throws IOException {
        jdbcTemplate.execute("drop schema if exists analytics cascade");
        csv = dir.resolve("customers.csv");
        Files.writeString(csv, """
                id,name,score,updated_at
                1,Fictitious A,10,2026-03-01T01:00:00Z
                2,Fictitious B,abc,2026-03-01T02:00:00Z
                3,Fictitious C,30,2026-03-01T03:00:00Z
                """);
    }

    @AfterEach
    void tearDown() {
        scheduler.unscheduleAll();
        await().atMost(Duration.ofSeconds(20)).until(() -> runningRuns() == 0);
    }

    @Test
    void manualTriggerRunsInTheBackgroundAndRecordsTheOutcome() throws Exception {
        createPipeline("customers", csv.toString(), "");

        ResponseEntity<String> response = restTemplate.postForEntity("/api/pipelines/customers/runs", null, String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        JsonNode accepted = objectMapper.readTree(response.getBody());
        assertThat(accepted.path("trigger").asText()).isEqualTo("MANUAL");
        long runId = accepted.path("id").asLong();
        assertThat(response.getHeaders().getLocation()).hasToString("/api/runs/" + runId);

        Run run = awaitFinished(runId);

        assertThat(run.status()).isEqualTo(RunStatus.SUCCEEDED);
        assertThat(run.rowsRead()).isEqualTo(3);
        assertThat(run.rowsLoaded()).isEqualTo(2);
        assertThat(run.rowsRejected()).isEqualTo(1);
        assertThat(run.watermark()).isEqualTo("2026-03-01T03:00Z");
        assertThat(run.durationMs()).isNotNull().isNotNegative();
        assertThat(run.finishedAt()).isAfterOrEqualTo(run.startedAt());
        assertThat(jdbcTemplate.queryForObject("select run_id from datasync.dead_letters", Long.class)).isEqualTo(runId);

        JsonNode fetched = objectMapper.readTree(restTemplate.getForEntity("/api/runs/" + runId, String.class).getBody());
        assertThat(fetched.path("status").asText()).isEqualTo("SUCCEEDED");
        assertThat(fetched.path("rowsLoaded").asLong()).isEqualTo(2);
    }

    @Test
    void failedRunKeepsTheError() {
        createPipeline("broken", dir.resolve("missing.csv").toString(), "");

        long runId = objectMapperId(restTemplate.postForEntity("/api/pipelines/broken/runs", null, String.class));
        Run run = awaitFinished(runId);

        assertThat(run.status()).isEqualTo(RunStatus.FAILED);
        assertThat(run.error()).startsWith("SourceException: CSV file").contains("does not exist");
        assertThat(run.durationMs()).isNotNull();
    }

    @Test
    void refusesASecondRunWhileOneIsActive() {
        createPipeline("customers", csv.toString(), "");
        Run active = runRepository.start("customers", RunTrigger.MANUAL);

        ResponseEntity<String> response = restTemplate.postForEntity("/api/pipelines/customers/runs", null, String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(response.getBody()).contains("already has a run in progress");
        runRepository.fail(active.id(), "test cleanup");
    }

    @Test
    void databaseConstraintAllowsOnlyOneRunningRunPerPipeline() {
        createPipeline("customers", csv.toString(), "");
        runRepository.start("customers", RunTrigger.SCHEDULED);

        assertThat(catchThrowable(() -> runRepository.start("customers", RunTrigger.MANUAL)))
                .isInstanceOf(RunAlreadyActiveException.class);
        assertThat(jdbcTemplate.queryForObject("select count(*) from datasync.runs where status = 'RUNNING'", Integer.class))
                .isEqualTo(1);
        recovery.run(null);
    }

    @Test
    void startupRecoveryFailsRunsLeftRunningByADeadProcess() {
        createPipeline("customers", csv.toString(), "");
        Run orphan = runRepository.start("customers", RunTrigger.MANUAL);

        recovery.run(null);

        Run recovered = runRepository.findById(orphan.id()).orElseThrow();
        assertThat(recovered.status()).isEqualTo(RunStatus.FAILED);
        assertThat(recovered.error()).contains("Interrupted");
    }

    @Test
    void historyIsNewestFirstAndLimited() {
        createPipeline("customers", csv.toString(), "");
        for (int i = 0; i < 3; i++) {
            awaitFinished(objectMapperId(restTemplate.postForEntity("/api/pipelines/customers/runs", null, String.class)));
        }

        JsonNode history = readJson(restTemplate.getForEntity("/api/pipelines/customers/runs?limit=2", String.class));

        assertThat(history.size()).isEqualTo(2);
        assertThat(history.get(0).path("id").asLong()).isGreaterThan(history.get(1).path("id").asLong());
        assertThat(restTemplate.getForEntity("/api/runs/999999", String.class).getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(restTemplate.postForEntity("/api/pipelines/unknown/runs", null, String.class).getStatusCode())
                .isEqualTo(HttpStatus.NOT_FOUND);
    }

    @Test
    void cronScheduleTriggersRuns() {
        createPipeline("every-second", csv.toString(), """
                schedule:
                  cron: "* * * * * *"
                """);

        assertThat(scheduler.scheduledPipelines()).contains("every-second");
        await().atMost(Duration.ofSeconds(15)).until(() -> runRepository.findByPipeline("every-second", 10).stream()
                .anyMatch(run -> run.trigger() == RunTrigger.SCHEDULED && run.status() == RunStatus.SUCCEEDED));
    }

    @Test
    void scheduledTickIsSkippedAndCountedWhenThePreviousRunIsStillActive() {
        createPipeline("customers", csv.toString(), "");
        Run active = runRepository.start("customers", RunTrigger.MANUAL);
        double before = skippedCount("customers");

        scheduler.fire("customers");

        assertThat(skippedCount("customers")).isEqualTo(before + 1);
        assertThat(runRepository.findByPipeline("customers", 10)).hasSize(1);
        runRepository.fail(active.id(), "test cleanup");
    }

    @Test
    void exposesMicrometerMetrics() {
        createPipeline("metered", csv.toString(), "");

        awaitFinished(objectMapperId(restTemplate.postForEntity("/api/pipelines/metered/runs", null, String.class)));

        assertThat(meterRegistry.get("datasync.rows.loaded").tag("pipeline", "metered").counter().count()).isEqualTo(2.0);
        assertThat(meterRegistry.get("datasync.rows.rejected").tag("pipeline", "metered").counter().count()).isEqualTo(1.0);
        assertThat(meterRegistry.get("datasync.run.duration").tag("pipeline", "metered").tag("status", "SUCCEEDED")
                .timer().count()).isEqualTo(1L);
        ResponseEntity<String> metric = restTemplate.getForEntity("/actuator/metrics/datasync.rows.loaded", String.class);
        assertThat(metric.getStatusCode()).isEqualTo(HttpStatus.OK);
    }

    private void createPipeline(String name, String path, String extra) {
        pipelines.create("""
                name: %s
                source: {type: csv, path: "%s", inferenceSampleSize: 1}
                destination: {type: postgres, schema: analytics, table: %s, primaryKey: [id]}
                sync: {mode: incremental, cursorField: updated_at}
                %s""".formatted(name, path, name.replace('-', '_'), extra), PipelineDefinitionParser.Format.YAML);
    }

    private Run awaitFinished(long runId) {
        await().atMost(Duration.ofSeconds(20)).until(() ->
                runRepository.findById(runId).map(run -> run.status() != RunStatus.RUNNING).orElse(false));
        return runRepository.findById(runId).orElseThrow();
    }

    private long objectMapperId(ResponseEntity<String> response) {
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        return readJson(response).path("id").asLong();
    }

    private JsonNode readJson(ResponseEntity<String> response) {
        try {
            return objectMapper.readTree(response.getBody());
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    private double skippedCount(String pipeline) {
        var counter = meterRegistry.find("datasync.runs.skipped").tag("pipeline", pipeline).counter();
        return counter == null ? 0 : counter.count();
    }

    private int runningRuns() {
        Integer running = jdbcTemplate.queryForObject("select count(*) from datasync.runs where status = 'RUNNING'", Integer.class);
        return running == null ? 0 : running;
    }
}
