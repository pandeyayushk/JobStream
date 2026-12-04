package io.github.pandeyayushk.jobstream.schedule;

import java.time.Duration;
import java.util.Objects;
import java.util.function.BooleanSupplier;

/** Uses a monitor so shutdown can wake a waiting loop without interrupting an in-flight poll. */
final class MonitorSchedulerWaiter implements SchedulerWaiter {
    private final Object monitor = new Object();

    @Override
    public boolean await(Duration duration, BooleanSupplier stopRequested) throws InterruptedException {
        Objects.requireNonNull(duration, "Wait duration cannot be null");
        long remaining = duration.toNanos();
        long deadline = System.nanoTime() + remaining;
        synchronized (monitor) {
            while (!stopRequested.getAsBoolean() && remaining > 0) {
                long millis = remaining / 1_000_000;
                int nanos = (int) (remaining % 1_000_000);
                monitor.wait(millis, nanos);
                remaining = deadline - System.nanoTime();
            }
        }
        return !stopRequested.getAsBoolean();
    }

    @Override
    public void signalStop() {
        synchronized (monitor) {
            monitor.notifyAll();
        }
    }
}
