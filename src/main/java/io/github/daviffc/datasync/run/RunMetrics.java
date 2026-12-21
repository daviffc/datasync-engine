package io.github.daviffc.datasync.run;

import io.github.daviffc.datasync.sync.SyncResult;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Micrometer meters, exposed at {@code /actuator/metrics} and {@code /actuator/prometheus}:
 * <ul>
 *   <li>{@code datasync.rows.read|loaded|rejected} counters per pipeline;</li>
 *   <li>{@code datasync.run.duration} timer per pipeline and final status;</li>
 *   <li>{@code datasync.runs.skipped} scheduled runs skipped because the previous one was still running;</li>
 *   <li>{@code datasync.runs.active} gauge.</li>
 * </ul>
 */
@Component
public class RunMetrics {

    private final MeterRegistry registry;
    private final AtomicInteger active = new AtomicInteger();

    public RunMetrics(MeterRegistry registry) {
        this.registry = registry;
        registry.gauge("datasync.runs.active", active);
    }

    void started() {
        active.incrementAndGet();
    }

    void succeeded(String pipeline, SyncResult result, Duration duration) {
        active.decrementAndGet();
        counter("datasync.rows.read", pipeline).increment(result.rowsRead());
        counter("datasync.rows.loaded", pipeline).increment(result.rowsLoaded());
        counter("datasync.rows.rejected", pipeline).increment(result.rowsRejected());
        timer(pipeline, RunStatus.SUCCEEDED).record(duration);
    }

    void failed(String pipeline, Duration duration) {
        active.decrementAndGet();
        timer(pipeline, RunStatus.FAILED).record(duration);
    }

    void skipped(String pipeline) {
        counter("datasync.runs.skipped", pipeline).increment();
    }

    private Counter counter(String name, String pipeline) {
        return Counter.builder(name).tag("pipeline", pipeline).register(registry);
    }

    private Timer timer(String pipeline, RunStatus status) {
        return Timer.builder("datasync.run.duration")
                .tag("pipeline", pipeline)
                .tag("status", status.name())
                .register(registry);
    }
}
