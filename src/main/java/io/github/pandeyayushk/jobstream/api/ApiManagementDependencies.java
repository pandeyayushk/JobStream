package io.github.pandeyayushk.jobstream.api;

import io.github.pandeyayushk.jobstream.persistence.JobRepository;
import io.github.pandeyayushk.jobstream.metrics.JobMetrics;
import io.github.pandeyayushk.jobstream.queue.JobQueue;
import io.github.pandeyayushk.jobstream.queue.QueueCoordinator;
import io.github.pandeyayushk.jobstream.queue.QueueRegistry;
import io.github.pandeyayushk.jobstream.retry.DeadLetterQueue;
import io.github.pandeyayushk.jobstream.worker.WorkerRegistry;

import java.util.Objects;

/** Application services exposed by the management API. */
public record ApiManagementDependencies(
        QueueCoordinator queueCoordinator,
        JobRepository jobRepository,
        QueueRegistry queueRegistry,
        JobQueue jobQueue,
        WorkerRegistry workerRegistry,
        DeadLetterQueue deadLetterQueue,
        JobMetrics jobMetrics
) {
    public ApiManagementDependencies {
        Objects.requireNonNull(queueCoordinator, "QueueCoordinator cannot be null");
        Objects.requireNonNull(jobRepository, "JobRepository cannot be null");
        Objects.requireNonNull(queueRegistry, "QueueRegistry cannot be null");
        Objects.requireNonNull(jobQueue, "JobQueue cannot be null");
        Objects.requireNonNull(workerRegistry, "WorkerRegistry cannot be null");
        Objects.requireNonNull(deadLetterQueue, "DeadLetterQueue cannot be null");
        Objects.requireNonNull(jobMetrics, "JobMetrics cannot be null");
    }
}
