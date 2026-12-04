package io.github.pandeyayushk.jobstream.config;

import java.time.Duration;
import java.util.Objects;

/** Scheduler loop settings loaded for composition; this record does not start polling. */
public record SchedulerRuntimeConfig(Duration pollInterval, int batchSize) {
    public static final Duration DEFAULT_POLL_INTERVAL = Duration.ofMillis(250);
    public static final int DEFAULT_BATCH_SIZE = 100;
    public static final int MAX_BATCH_SIZE = 10_000;

    public SchedulerRuntimeConfig {
        Objects.requireNonNull(pollInterval, "Scheduler poll interval cannot be null");
        if (pollInterval.isZero() || pollInterval.isNegative()
                || pollInterval.compareTo(Duration.ofMinutes(5)) > 0) {
            throw new IllegalArgumentException("Scheduler poll interval must be between 1 millisecond and 5 minutes");
        }
        if (batchSize < 1 || batchSize > MAX_BATCH_SIZE) {
            throw new IllegalArgumentException("Scheduler batch size must be between 1 and " + MAX_BATCH_SIZE);
        }
    }

    public static SchedulerRuntimeConfig defaults() {
        return new SchedulerRuntimeConfig(DEFAULT_POLL_INTERVAL, DEFAULT_BATCH_SIZE);
    }
}
