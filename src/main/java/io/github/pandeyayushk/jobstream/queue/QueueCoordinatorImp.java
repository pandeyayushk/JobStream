package io.github.pandeyayushk.jobstream.queue;

import io.github.pandeyayushk.jobstream.job.Job;
import io.github.pandeyayushk.jobstream.job.JobStatus;
import io.github.pandeyayushk.jobstream.metrics.JobMetrics;
import io.github.pandeyayushk.jobstream.redis.RedisEpochMillisScore;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

public class QueueCoordinatorImp implements QueueCoordinator {

    private final JobSubmissionStore submissionStore;
    private final DelayedJobSubmissionStore delayedSubmissionStore;
    private final JobMetrics metrics;
    private final Clock clock;

    public QueueCoordinatorImp(JobSubmissionStore submissionStore) {
        this(submissionStore, null, JobMetrics.noop(), Clock.systemUTC());
    }

    public QueueCoordinatorImp(JobSubmissionStore submissionStore, JobMetrics metrics) {
        this(submissionStore, null, metrics, Clock.systemUTC());
    }

    public QueueCoordinatorImp(JobSubmissionStore submissionStore, DelayedJobSubmissionStore delayedSubmissionStore,
                               JobMetrics metrics) {
        this(submissionStore, delayedSubmissionStore, metrics, Clock.systemUTC());
    }

    public QueueCoordinatorImp(JobSubmissionStore submissionStore, DelayedJobSubmissionStore delayedSubmissionStore,
                               JobMetrics metrics, Clock clock) {
        this.submissionStore = Objects.requireNonNull(
                submissionStore,
                "JobSubmissionStore cannot be null"
        );
        this.delayedSubmissionStore = delayedSubmissionStore;
        this.metrics = Objects.requireNonNull(metrics, "JobMetrics cannot be null");
        this.clock = Objects.requireNonNull(clock, "Clock cannot be null");
    }

    @Override
    public Job submit(Job job, String queueName) {
        Objects.requireNonNull(job, "Job cannot be null");

        if (queueName == null || queueName.isBlank()) {
            throw new IllegalArgumentException(
                    "Queue name cannot be null or blank"
            );
        }

        Job queuedJob = job.withStatus(JobStatus.QUEUED);

        Job persisted = submissionStore.submit(job, queuedJob, queueName);
        JobMetrics.recordSafely(metrics::recordJobSubmitted);
        return persisted;
    }

    @Override
    public Job submitDelayed(Job job, String queueName, Duration delay) {
        Objects.requireNonNull(job, "Job cannot be null");
        validateQueueName(queueName);
        Objects.requireNonNull(delay, "Delay cannot be null");
        if (delay.isNegative()) throw new IllegalArgumentException("Delay cannot be negative");
        if (delay.isZero()) return submit(job, queueName);
        if (job.status() != JobStatus.PENDING) {
            throw new IllegalArgumentException("Only a new PENDING Job can be submitted with a delay");
        }
        if (delayedSubmissionStore == null) {
            throw new UnsupportedOperationException("Delayed submission is not configured");
        }

        final long delayMillis;
        final long dueMillis;
        try {
            delayMillis = delay.toMillis();
            if (delayMillis <= 0) throw new IllegalArgumentException("Delay must be at least one millisecond");
            dueMillis = Math.addExact(clock.millis(), delayMillis);
        } catch (ArithmeticException overflow) {
            throw new IllegalArgumentException("Delay produces an out-of-range execution timestamp", overflow);
        }
        RedisEpochMillisScore.fromEpochMillis(dueMillis);
        Instant executeAt = Instant.ofEpochMilli(dueMillis);
        Job scheduled = job.withScheduledAt(executeAt);
        Job persisted = delayedSubmissionStore.submitDelayed(scheduled, executeAt, queueName);
        JobMetrics.recordSafely(metrics::recordJobSubmitted);
        return persisted;
    }

    private static void validateQueueName(String queueName) {
        if (queueName == null || queueName.isBlank()) {
            throw new IllegalArgumentException("Queue name cannot be null or blank");
        }
    }
}
