package io.github.daviffc.datasync.run;

import io.github.daviffc.datasync.pipeline.Pipeline;
import io.github.daviffc.datasync.pipeline.PipelineService;
import io.github.daviffc.datasync.sync.SyncEngine;
import io.github.daviffc.datasync.sync.SyncResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.core.task.TaskExecutor;
import org.springframework.core.task.TaskRejectedException;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.List;

/**
 * Starts runs and records their outcome. A run row is inserted synchronously (that is where
 * concurrent starts are rejected) and the sync itself executes on a bounded thread pool.
 */
@Service
public class RunService {

    private static final Logger log = LoggerFactory.getLogger(RunService.class);
    private static final int MAX_ERROR_LENGTH = 4_000;

    private final PipelineService pipelines;
    private final RunRepository runs;
    private final SyncEngine engine;
    private final RunMetrics metrics;
    private final TaskExecutor executor;

    public RunService(PipelineService pipelines, RunRepository runs, SyncEngine engine, RunMetrics metrics,
                      @Qualifier("syncExecutor") TaskExecutor executor) {
        this.pipelines = pipelines;
        this.runs = runs;
        this.engine = engine;
        this.metrics = metrics;
        this.executor = executor;
    }

    /**
     * @throws io.github.daviffc.datasync.pipeline.PipelineNotFoundException if the pipeline does not exist
     * @throws RunAlreadyActiveException                                     if it is already running
     */
    public Run trigger(String pipelineName, RunTrigger trigger) {
        Pipeline pipeline = pipelines.get(pipelineName);
        Run run = runs.start(pipeline.name(), trigger);
        metrics.started();
        try {
            executor.execute(() -> execute(pipeline, run));
        } catch (TaskRejectedException e) {
            runs.fail(run.id(), "Rejected: the sync executor is saturated");
            metrics.failed(pipeline.name(), Duration.ZERO);
            throw e;
        }
        log.info("Run {} of '{}' started ({})", run.id(), pipeline.name(), trigger);
        return run;
    }

    public Run get(long id) {
        return runs.findById(id).orElseThrow(() -> new RunNotFoundException(id));
    }

    public List<Run> history(String pipelineName, int limit) {
        pipelines.get(pipelineName);
        return runs.findByPipeline(pipelineName, Math.max(1, Math.min(limit, 500)));
    }

    private void execute(Pipeline pipeline, Run run) {
        long started = System.nanoTime();
        try {
            SyncResult result = engine.sync(pipeline, run.id());
            runs.succeed(run.id(), result);
            metrics.succeeded(pipeline.name(), result, Duration.ofNanos(System.nanoTime() - started));
            log.info("Run {} of '{}' succeeded: {}", run.id(), pipeline.name(), result);
        } catch (Exception e) {
            runs.fail(run.id(), describe(e));
            metrics.failed(pipeline.name(), Duration.ofNanos(System.nanoTime() - started));
            log.error("Run {} of '{}' failed", run.id(), pipeline.name(), e);
        }
    }

    private static String describe(Throwable e) {
        String message = e.getClass().getSimpleName() + ": " + e.getMessage();
        return message.length() > MAX_ERROR_LENGTH ? message.substring(0, MAX_ERROR_LENGTH) : message;
    }
}
