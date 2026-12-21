package io.github.daviffc.datasync.run;

import io.github.daviffc.datasync.pipeline.Pipeline;
import io.github.daviffc.datasync.pipeline.PipelineCreatedEvent;
import io.github.daviffc.datasync.pipeline.PipelineNotFoundException;
import io.github.daviffc.datasync.pipeline.PipelineService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.scheduling.TaskScheduler;
import org.springframework.scheduling.support.CronTrigger;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledFuture;

/**
 * Fires runs of pipelines that declare a cron {@code schedule}. A tick that finds the previous run
 * still active is skipped and counted, never queued: queuing would pile up runs behind a slow one.
 */
@Component
public class PipelineScheduler {

    private static final Logger log = LoggerFactory.getLogger(PipelineScheduler.class);

    private final PipelineService pipelines;
    private final RunService runs;
    private final RunMetrics metrics;
    private final TaskScheduler scheduler;
    private final Map<String, ScheduledFuture<?>> scheduled = new ConcurrentHashMap<>();

    public PipelineScheduler(PipelineService pipelines, RunService runs, RunMetrics metrics,
                             @Qualifier("pipelineTaskScheduler") TaskScheduler scheduler) {
        this.pipelines = pipelines;
        this.runs = runs;
        this.metrics = metrics;
        this.scheduler = scheduler;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void scheduleExistingPipelines() {
        pipelines.list().forEach(this::schedule);
    }

    @EventListener
    public void onPipelineCreated(PipelineCreatedEvent event) {
        schedule(event.pipeline());
    }

    public void schedule(Pipeline pipeline) {
        if (pipeline.definition().schedule() == null) {
            return;
        }
        String cron = pipeline.definition().schedule().cron();
        ScheduledFuture<?> future = scheduler.schedule(() -> fire(pipeline.name()), new CronTrigger(cron));
        ScheduledFuture<?> previous = scheduled.put(pipeline.name(), future);
        if (previous != null) {
            previous.cancel(false);
        }
        log.info("Scheduled pipeline '{}' with cron '{}'", pipeline.name(), cron);
    }

    public Set<String> scheduledPipelines() {
        return Set.copyOf(scheduled.keySet());
    }

    public void unscheduleAll() {
        scheduled.values().forEach(future -> future.cancel(false));
        scheduled.clear();
    }

    /** One cron tick. Public so tests can drive it without waiting for the clock. */
    public void fire(String pipelineName) {
        try {
            runs.trigger(pipelineName, RunTrigger.SCHEDULED);
        } catch (RunAlreadyActiveException e) {
            metrics.skipped(pipelineName);
            log.info("Skipped scheduled run of '{}': the previous run is still active", pipelineName);
        } catch (PipelineNotFoundException e) {
            ScheduledFuture<?> future = scheduled.remove(pipelineName);
            if (future != null) {
                future.cancel(false);
            }
            log.warn("Unscheduled '{}': the pipeline no longer exists", pipelineName);
        } catch (RuntimeException e) {
            log.error("Scheduled run of '{}' could not start", pipelineName, e);
        }
    }
}
