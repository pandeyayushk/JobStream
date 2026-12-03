package io.github.pandeyayushk.jobstream.schedule;

import java.time.Duration;
import java.util.function.BooleanSupplier;

/** Interruptible, stop-aware wait between scheduler polls. */
interface SchedulerWaiter {
    boolean await(Duration duration, BooleanSupplier stopRequested) throws InterruptedException;

    void signalStop();
}
