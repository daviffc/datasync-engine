package io.github.daviffc.datasync.run;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;

/**
 * On startup, runs still marked RUNNING belong to a process that died; marking them FAILED frees
 * the one-active-run slot of their pipelines. It runs before the pipeline seeder, which may start runs. Data is safe: whatever those runs committed is
 * consistent with the stored watermark, and the next run resumes from it.
 */
@Component
@Order(0)
public class RunRecovery implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(RunRecovery.class);

    private final RunRepository runs;

    public RunRecovery(RunRepository runs) {
        this.runs = runs;
    }

    @Override
    public void run(ApplicationArguments args) {
        int interrupted = runs.failInterrupted();
        if (interrupted > 0) {
            log.warn("Marked {} interrupted run(s) as FAILED", interrupted);
        }
    }
}
