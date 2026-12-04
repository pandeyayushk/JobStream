package io.github.pandeyayushk.jobstream.executor;

import java.util.Objects;
import java.util.Optional;

/** One explicit mapping between a persisted Job type and its application handler. */
public record JobExecutorRegistration(String jobType, JobExecutor executor,
                                      Optional<JobTypeDefinition> inputDefinition) {
    public JobExecutorRegistration {
        if (jobType == null || jobType.isBlank()) {
            throw new IllegalArgumentException("Job executor type cannot be blank");
        }
        Objects.requireNonNull(executor, "Job executor cannot be null");
        inputDefinition = Objects.requireNonNull(inputDefinition, "Input definition cannot be null");
        inputDefinition.ifPresent(definition -> {
            if (!jobType.equals(definition.jobType())) {
                throw new IllegalArgumentException("Input definition Job type must match registration type");
            }
        });
    }

    /** Preserves the original source-compatible registration form without prompt metadata. */
    public JobExecutorRegistration(String jobType, JobExecutor executor) {
        this(jobType, executor, Optional.empty());
    }

    public JobExecutorRegistration(String jobType, JobExecutor executor, JobTypeDefinition definition) {
        this(jobType, executor, Optional.of(Objects.requireNonNull(definition, "Input definition cannot be null")));
    }
}
