package io.github.pandeyayushk.jobstream.config;

import java.time.Duration;
import java.util.Objects;

/** Worker settings loaded for composition; this record does not start a Worker. */
public record WorkerRuntimeConfig(String queueName, int concurrency, Duration shutdownTimeout) {
    public static final int DEFAULT_CONCURRENCY = 4;
    public static final int MAX_CONCURRENCY = 256;
    public static final Duration DEFAULT_SHUTDOWN_TIMEOUT = Duration.ofSeconds(30);

    public WorkerRuntimeConfig {
        if (queueName == null || queueName.isBlank()) {
            throw new IllegalArgumentException("Worker queue cannot be blank");
        }
        if (concurrency < 1 || concurrency > MAX_CONCURRENCY) {
            throw new IllegalArgumentException("Worker concurrency must be between 1 and " + MAX_CONCURRENCY);
        }
        Objects.requireNonNull(shutdownTimeout, "Worker shutdown timeout cannot be null");
        if (shutdownTimeout.isZero() || shutdownTimeout.isNegative()
                || shutdownTimeout.compareTo(Duration.ofMinutes(10)) > 0) {
            throw new IllegalArgumentException("Worker shutdown timeout must be between 1 millisecond and 10 minutes");
        }
    }

    public static WorkerRuntimeConfig defaults() {
        return new WorkerRuntimeConfig("default", DEFAULT_CONCURRENCY, DEFAULT_SHUTDOWN_TIMEOUT);
    }
}
