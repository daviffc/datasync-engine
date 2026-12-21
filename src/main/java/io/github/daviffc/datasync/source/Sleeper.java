package io.github.daviffc.datasync.source;

import java.time.Duration;

/**
 * Indirection over {@link Thread#sleep} so retry policies can be tested without real waits.
 */
@FunctionalInterface
public interface Sleeper {

    Sleeper SYSTEM = duration -> Thread.sleep(duration.toMillis());

    void sleep(Duration duration) throws InterruptedException;
}
