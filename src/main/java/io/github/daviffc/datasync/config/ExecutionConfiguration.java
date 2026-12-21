package io.github.daviffc.datasync.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;

@Configuration(proxyBeanMethods = false)
public class ExecutionConfiguration {

    /** Bounded pool that executes syncs; the queue absorbs bursts of manual and scheduled triggers. */
    @Bean
    public ThreadPoolTaskExecutor syncExecutor(@Value("${datasync.runs.max-concurrent:4}") int maxConcurrent,
                                               @Value("${datasync.runs.queue-capacity:100}") int queueCapacity) {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setThreadNamePrefix("sync-");
        executor.setCorePoolSize(maxConcurrent);
        executor.setMaxPoolSize(maxConcurrent);
        executor.setQueueCapacity(queueCapacity);
        executor.setWaitForTasksToCompleteOnShutdown(true);
        executor.setAwaitTerminationSeconds(30);
        return executor;
    }

    /** Fires cron ticks only; the syncs themselves run on {@link #syncExecutor}. */
    @Bean
    public ThreadPoolTaskScheduler pipelineTaskScheduler() {
        ThreadPoolTaskScheduler scheduler = new ThreadPoolTaskScheduler();
        scheduler.setThreadNamePrefix("cron-");
        scheduler.setPoolSize(1);
        return scheduler;
    }
}
