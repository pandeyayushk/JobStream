package io.github.pandeyayushk.jobstream.executor;

import java.util.Objects;

/** One explicit mapping between a persisted Job type and its application handler. */
public record JobExecutorRegistration(String jobType, JobExecutor executor) {
    public JobExecutorRegistration {
        if (jobType == null || jobType.isBlank()) {
            throw new IllegalArgumentException("Job executor type cannot be blank");
        }
        Objects.requireNonNull(executor, "Job executor cannot be null");
    }
}
