package io.github.pandeyayushk.jobstream.worker;

import io.github.pandeyayushk.jobstream.executor.ExecutionResult;
import io.github.pandeyayushk.jobstream.executor.ExecutorRegistry;
import io.github.pandeyayushk.jobstream.executor.JobExecutor;
import io.github.pandeyayushk.jobstream.job.Job;
import io.github.pandeyayushk.jobstream.job.JobId;
import io.github.pandeyayushk.jobstream.job.JobStatus;
import io.github.pandeyayushk.jobstream.metrics.JobMetrics;
import io.github.pandeyayushk.jobstream.persistence.JobRepository;
import io.github.pandeyayushk.jobstream.queue.JobQueue;
import io.github.pandeyayushk.jobstream.retry.DeadLetterQueue;
import io.github.pandeyayushk.jobstream.retry.RetryPolicy;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.IntFunction;
import java.util.function.Supplier;

public class Worker {


    private final WorkerId workerId;
    private final JobQueue queue;
    private final JobRepository jobRepository;
    private final WorkerRegistry workerRegistry;
    private final ExecutorRegistry executorRegistry;
    private final WorkerConfig config;
    private final RetryPolicy retryPolicy;
    private final DeadLetterQueue deadLetterQueue;
    private final JobMetrics metrics;
    private final JobClaimStore claimStore;
    private final Supplier<ScheduledExecutorService> heartbeatExecutorFactory;
    private final IntFunction<ScheduledExecutorService> claimRenewalExecutorFactory;

    private volatile WorkerStatus status;

    private ExecutorService processingExecutor;
    private ExecutorService acquisitionExecutor;
    private ScheduledExecutorService heartbeatExecutor;
    private ScheduledExecutorService claimRenewalExecutor;
    private ScheduledExecutorService retryExecutor;

    private Semaphore processingPermits;

    private Instant startedAt;

    public Worker(
            WorkerId workerId,
            JobQueue queue,
            JobRepository jobRepository,
            WorkerRegistry workerRegistry,
            ExecutorRegistry executorRegistry,
            RetryPolicy retryPolicy,
            DeadLetterQueue deadLetterQueue,
            WorkerConfig config
    ) {
        this(workerId, queue, jobRepository, workerRegistry, executorRegistry,
                retryPolicy, deadLetterQueue, config, JobMetrics.noop());
    }

    public Worker(
            WorkerId workerId,
            JobQueue queue,
            JobRepository jobRepository,
            WorkerRegistry workerRegistry,
            ExecutorRegistry executorRegistry,
            RetryPolicy retryPolicy,
            DeadLetterQueue deadLetterQueue,
            WorkerConfig config,
            JobMetrics metrics
    ) {
        this(workerId, queue, jobRepository, workerRegistry, executorRegistry, retryPolicy, deadLetterQueue,
                config, metrics, queue instanceof io.github.pandeyayushk.jobstream.queue.RedisJobQueue redisQueue
                        ? redisQueue.claimStore() : null);
    }

    /** Explicit claim-store injection for process composition and deterministic Worker tests. */
    public Worker(
            WorkerId workerId,
            JobQueue queue,
            JobRepository jobRepository,
            WorkerRegistry workerRegistry,
            ExecutorRegistry executorRegistry,
            RetryPolicy retryPolicy,
            DeadLetterQueue deadLetterQueue,
            WorkerConfig config,
            JobMetrics metrics,
            JobClaimStore claimStore
    ) {
        this(workerId, queue, jobRepository, workerRegistry, executorRegistry, retryPolicy, deadLetterQueue,
                config, metrics, claimStore, Executors::newSingleThreadScheduledExecutor,
                Executors::newScheduledThreadPool);
    }

    Worker(
            WorkerId workerId,
            JobQueue queue,
            JobRepository jobRepository,
            WorkerRegistry workerRegistry,
            ExecutorRegistry executorRegistry,
            RetryPolicy retryPolicy,
            DeadLetterQueue deadLetterQueue,
            WorkerConfig config,
            JobMetrics metrics,
            JobClaimStore claimStore,
            Supplier<ScheduledExecutorService> heartbeatExecutorFactory,
            IntFunction<ScheduledExecutorService> claimRenewalExecutorFactory
    ) {
        this.workerId = Objects.requireNonNull(
                workerId,
                "WorkerId cannot be null"
        );

        this.queue = Objects.requireNonNull(
                queue,
                "JobQueue cannot be null"
        );

        this.jobRepository = Objects.requireNonNull(
                jobRepository,
                "JobRepository cannot be null"
        );

        this.workerRegistry = Objects.requireNonNull(
                workerRegistry,
                "WorkerRegistry cannot be null"
        );

        this.executorRegistry = Objects.requireNonNull(
                executorRegistry,
                "ExecutorRegistry cannot be null"
        );

        this.retryPolicy = Objects.requireNonNull(
                retryPolicy,
                "RetryPolicy cannot be null"
        );

        this.deadLetterQueue = Objects.requireNonNull(
                deadLetterQueue,
                "DeadLetterQueue cannot be null"
        );

        this.config = Objects.requireNonNull(
                config,
                "WorkerConfig cannot be null"
        );
        this.metrics = Objects.requireNonNull(metrics, "JobMetrics cannot be null");
        this.claimStore = claimStore;
        this.heartbeatExecutorFactory = Objects.requireNonNull(heartbeatExecutorFactory);
        this.claimRenewalExecutorFactory = Objects.requireNonNull(claimRenewalExecutorFactory);

        this.status = WorkerStatus.STOPPED;
    }

    public WorkerStatus status() {
        return status;
    }

    public synchronized void start() {
        if (status != WorkerStatus.STOPPED) {
            throw new WorkerException(
                    "Worker cannot start from status " + status
            );
        }

        startedAt = Instant.now();
        status = WorkerStatus.STARTING;

        WorkerInfo startingInfo =
                new WorkerInfo(
                        workerId,
                        WorkerStatus.STARTING,
                        startedAt
                );

        try {
            workerRegistry.register(startingInfo);

            processingExecutor =
                    Executors.newFixedThreadPool(
                            config.concurrency()
                    );

            acquisitionExecutor =
                    Executors.newSingleThreadExecutor();

            heartbeatExecutor = Objects.requireNonNull(heartbeatExecutorFactory.get());

            if (claimStore != null) {
                // Renewals are isolated from registry heartbeats and have a fixed thread bound
                // equal to maximum simultaneous claims.
                claimRenewalExecutor = Objects.requireNonNull(
                        claimRenewalExecutorFactory.apply(config.concurrency()));
            }

            retryExecutor =
                    Executors.newScheduledThreadPool(
                            Math.max(1, config.concurrency())
                    );

            processingPermits =
                    new Semaphore(config.concurrency());

            heartbeatExecutor.scheduleAtFixedRate(
                    this::sendHeartbeat,
                    config.heartbeatInterval().toMillis(),
                    config.heartbeatInterval().toMillis(),
                    TimeUnit.MILLISECONDS
            );

            status = WorkerStatus.RUNNING;

            workerRegistry.register(
                    new WorkerInfo(
                            workerId,
                            WorkerStatus.RUNNING,
                            startedAt
                    )
            );

            acquisitionExecutor.submit(
                    this::acquisitionLoop
            );

        } catch (RuntimeException e) {
            cleanupAfterFailedStart();
            status = WorkerStatus.STOPPED;

            throw new WorkerException(
                    "Failed to start worker",
                    e
            );
        }
    }

    public synchronized void stop() {
        if (status == WorkerStatus.STOPPED) {
            return;
        }

        if (status != WorkerStatus.RUNNING) {
            return;
        }

        status = WorkerStatus.STOPPING;

        /*
         * First stop acquisition.
         *
         * The acquisition thread must finish before the processing
         * executor is shut down. Otherwise it could dequeue a job
         * and then fail to submit it for processing.
         */
        if (acquisitionExecutor != null) {
            acquisitionExecutor.shutdownNow();

            try {
                if (!acquisitionExecutor.awaitTermination(
                        config.shutdownTimeout().toMillis(),
                        TimeUnit.MILLISECONDS
                )) {
                    acquisitionExecutor.shutdownNow();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                acquisitionExecutor.shutdownNow();
            }
        }

        /*
         * Acquisition has stopped, so now allow already-running jobs
         * to finish.
         */
        if (processingExecutor != null) {
            processingExecutor.shutdown();

            try {
                if (!processingExecutor.awaitTermination(
                        config.shutdownTimeout().toMillis(),
                        TimeUnit.MILLISECONDS
                )) {
                    processingExecutor.shutdownNow();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                processingExecutor.shutdownNow();
            }
        }

        /*
         * Retry scheduling is independent from processing.
         *
         * Give already-scheduled retry tasks an opportunity to finish
         * within the normal shutdown window. If they cannot finish,
         * cancel them rather than keeping the worker alive indefinitely.
         */
        if (retryExecutor != null) {
            retryExecutor.shutdown();

            try {
                if (!retryExecutor.awaitTermination(
                        config.shutdownTimeout().toMillis(),
                        TimeUnit.MILLISECONDS
                )) {
                    retryExecutor.shutdownNow();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                retryExecutor.shutdownNow();
            }
        }

        stopScheduledExecutor(heartbeatExecutor);
        stopScheduledExecutor(claimRenewalExecutor);

        try {
            workerRegistry.deregister(workerId);
        } catch (WorkerException e) {
            status = WorkerStatus.STOPPED;
            throw e;
        }

        status = WorkerStatus.STOPPED;
    }

    private void acquisitionLoop() {
        while (status == WorkerStatus.RUNNING) {

            boolean permitAcquired = false;

            try {
                processingPermits.acquire();
                permitAcquired = true;

                if (status != WorkerStatus.RUNNING) {
                    processingPermits.release();
                    break;
                }

                if (claimStore != null) {
                    Optional<JobClaim> claim = claimStore.claimNext(
                            config.queueName(), workerId.toString(), config.claimLease());
                    if (claim.isEmpty()) {
                        processingPermits.release();
                        try { Thread.sleep(50); }
                        catch (InterruptedException e) { Thread.currentThread().interrupt(); break; }
                        continue;
                    }
                    if (status != WorkerStatus.RUNNING) {
                        // The durable claim remains recoverable by the scheduler after lease expiry.
                        processingPermits.release();
                        break;
                    }
                    try {
                        processingExecutor.submit(() -> processClaim(claim.get()));
                        permitAcquired = false;
                    } catch (RejectedExecutionException rejected) {
                        // Do not mutate or release a claim after executor rejection. Scheduler recovery
                        // owns the bounded, fenced recovery once this lease expires.
                        processingPermits.release();
                        if (status != WorkerStatus.RUNNING) break;
                    }
                    continue;
                }

                Optional<JobId> jobId = queue.dequeueNonBlocking(config.queueName());

                if (jobId.isEmpty()) {
                    processingPermits.release();

                    try {
                        Thread.sleep(50);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    }

                    continue;
                }

                /*
                 * Shutdown may have started while dequeue was blocking.
                 *
                 * Do not lose the dequeued job. Put it back into the
                 * queue because it has not been handed to a processor.
                 */
                if (status != WorkerStatus.RUNNING) {
                    queue.enqueue(
                            jobId.get(),
                            config.queueName()
                    );

                    processingPermits.release();
                    break;
                }

                try {
                    processingExecutor.submit(
                            () -> processJob(jobId.get())
                    );

                    permitAcquired = false;

                } catch (RejectedExecutionException e) {
                    /*
                     * The job was removed from the queue but the
                     * processing executor rejected it. Return the job
                     * to the queue so it is not lost during shutdown.
                     */
                    queue.enqueue(
                            jobId.get(),
                            config.queueName()
                    );

                    processingPermits.release();

                    if (status != WorkerStatus.RUNNING) {
                        break;
                    }
                }

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();

                if (permitAcquired) {
                    processingPermits.release();
                }

                break;

            } catch (RuntimeException e) {

                if (permitAcquired) {
                    processingPermits.release();
                }

                if (status != WorkerStatus.RUNNING) {
                    break;
                }
            }
        }
    }

    private void processClaim(JobClaim claim) {
        java.util.concurrent.atomic.AtomicBoolean ownershipLost = new java.util.concurrent.atomic.AtomicBoolean();
        java.util.concurrent.atomic.AtomicReference<java.util.concurrent.ScheduledFuture<?>> renewalRef =
                new java.util.concurrent.atomic.AtomicReference<>();
        java.util.concurrent.ScheduledFuture<?> renewal = null;
        try {
            renewal = claimRenewalExecutor.scheduleAtFixedRate(() -> {
                try {
                    if (!claimStore.renew(claim, config.claimLease())) {
                        ownershipLost.set(true);
                        java.util.concurrent.ScheduledFuture<?> task = renewalRef.get();
                        if (task != null) task.cancel(false);
                    }
                } catch (RuntimeException unavailable) {
                    // A failed renewal is fail-closed: no outcome is committed unless Redis
                    // confirms that this token still owns an unexpired claim.
                    ownershipLost.set(true);
                    java.util.concurrent.ScheduledFuture<?> task = renewalRef.get();
                    if (task != null) task.cancel(false);
                }
            }, config.claimRenewInterval().toMillis(), config.claimRenewInterval().toMillis(), TimeUnit.MILLISECONDS);
            renewalRef.set(renewal);

            Job processing = claim.job();
            JobExecutor executor = executorRegistry.get(processing.type()).orElse(null);
            ExecutionResult result = null;
            Throwable failure = null;
            if (executor == null) {
                failure = new IllegalStateException("No executor registered for job type: " + processing.type());
            } else {
                try { result = executor.execute(processing); }
                catch (Error fatal) { throw fatal; }
                catch (RuntimeException thrown) { failure = thrown; }
                if (failure == null && result == null) failure = new IllegalStateException("Executor returned null ExecutionResult");
                if (failure == null && !result.isSuccess()) {
                    ExecutionResult failedResult = result;
                    failure = failedResult.getErrorCause().orElseGet(() ->
                            new IllegalStateException(failedResult.getErrorMessage().orElse("Job execution failed")));
                    if (failure instanceof Error fatal) throw fatal;
                }
            }
            if (ownershipLost.get()) return;
            if (failure == null) {
                Job completed = processing.withStatus(JobStatus.COMPLETED)
                        .withRevision(Math.addExact(processing.revision(), 1));
                claimStore.complete(claim, completed);
                JobMetrics.recordSafely(metrics::recordJobCompleted);
                return;
            }
            disposeClaimFailure(claim, failure);
        } catch (RuntimeException ignored) {
            // Ownership conflicts and Redis failures must never be converted into a second
            // failure disposition. The durable claim is recovered after its lease expires.
        } finally {
            if (renewal != null) renewal.cancel(false);
            processingPermits.release();
        }
    }

    private void disposeClaimFailure(JobClaim claim, Throwable failure) {
        Job processing = claim.job();
        String reason = executionFailureMessage(failure);
        Job failed = processing.withStatus(JobStatus.FAILED)
                .withMetadata("failure.reason", reason);
        boolean retry;
        try {
            retry = retryPolicy.shouldRetry(failed, failure) && failed.retryCount() < failed.maxRetries();
        } catch (RuntimeException policyFailure) {
            retry = false;
            reason = "Retry policy evaluation failed";
        }
        if (retry) {
            Job retrying = null;
            Instant due = null;
            try {
                retrying = failed.withRetryAttempt(reason);
                Duration delay = Objects.requireNonNull(retryPolicy.computeBackoff(retrying));
                if (delay.isNegative()) throw new IllegalArgumentException("Negative retry delay");
                due = Instant.now().plus(delay);
                retrying = retrying.withScheduledAt(due)
                        .withRevision(Math.addExact(processing.revision(), 1));
            } catch (RuntimeException invalidRetry) {
                reason = "Retry backoff could not be calculated";
                retry = false;
            }
            if (retry) {
                // Redis errors/claim conflicts must escape to the caller's fail-closed path;
                // they must not be reinterpreted as a terminal application failure.
                claimStore.retry(claim, Objects.requireNonNull(retrying), Objects.requireNonNull(due));
                JobMetrics.recordSafely(metrics::recordJobFailed);
                JobMetrics.recordSafely(metrics::recordJobRetried);
                return;
            }
        }
        Job dead = failed.withMetadata("failure.reason", reason)
                .withStatus(JobStatus.DEAD)
                .withRevision(Math.addExact(processing.revision(), 1));
        claimStore.deadLetter(claim, dead);
        JobMetrics.recordSafely(metrics::recordJobFailed);
        JobMetrics.recordSafely(metrics::recordJobMovedToDlq);
    }

    private void processJob(JobId jobId) {
        try {
            Optional<Job> optionalJob =
                    jobRepository.findById(jobId);

            /*
             * Orphaned JobId.
             *
             * The queue contained a JobId that does not exist
             * in the authoritative repository. Do not allow this
             * to terminate the worker.
             */
            if (optionalJob.isEmpty()) {
                return;
            }

            Job job = optionalJob.get();

            /*
             * The queue should contain QUEUED jobs.
             * If the repository says otherwise, do not execute it.
             */
            if (job.status() != JobStatus.QUEUED) {
                return;
            }

            Job processingJob =
                    job.withStatus(JobStatus.PROCESSING);

            processingJob = jobRepository.save(processingJob);

            JobExecutor executor =
                    executorRegistry.get(processingJob.type())
                            .orElse(null);

            if (executor == null) {
                String reason =
                        "No executor registered for job type: "
                                + processingJob.type();

                handleFailure(
                        processingJob,
                        reason,
                        new IllegalStateException(reason)
                );

                return;
            }

            ExecutionResult result;

            try {
                result = executor.execute(processingJob);

            } catch (Throwable t) {
                handleFailure(
                        processingJob,
                        executionFailureMessage(t),
                        t
                );

                return;
            }

            if (result == null) {
                String reason =
                        "Executor returned null ExecutionResult";

                handleFailure(
                        processingJob,
                        reason,
                        new IllegalStateException(reason)
                );

                return;
            }

            if (result.isSuccess()) {
                Job completedJob =
                        processingJob.withStatus(
                                JobStatus.COMPLETED
                        );

                jobRepository.save(completedJob);
                JobMetrics.recordSafely(metrics::recordJobCompleted);
                return;
            }

            String reason =
                    result.getErrorMessage()
                            .orElse("Job execution failed");

            Throwable cause =
                    result.getErrorCause()
                            .orElseGet(
                                    () -> new RuntimeException(reason)
                            );

            handleFailure(
                    processingJob,
                    reason,
                    cause
            );

        } catch (RuntimeException e) {
            /*
             * A malformed/orphaned job or repository/runtime failure
             * must not terminate the worker processing thread.
             */
        } finally {
            processingPermits.release();
        }
    }

    private Job markFailed(Job job, String reason) {
        Job failedJob = job
                .withStatus(JobStatus.FAILED)
                .withMetadata("failure.reason", reason);

        failedJob = jobRepository.save(failedJob);
        JobMetrics.recordSafely(metrics::recordJobFailed);

        return failedJob;
    }

    private void handleFailure(
            Job job,
            String reason,
            Throwable cause
    ) {
        Job failedJob = markFailed(job, reason);

        boolean shouldRetry;

        try {
            shouldRetry =
                    retryPolicy.shouldRetry(
                            failedJob,
                            cause
                    );
        } catch (RuntimeException e) {
            /*
             * A broken retry policy must not leave the job in an
             * ambiguous retry state. Route the failure to the DLQ.
             */
            deadLetterQueue.moveToDeadLetter(
                    failedJob,
                    "Retry policy evaluation failed: "
                            + executionFailureMessage(e)
            );

            return;
        }

        if (!shouldRetry
                || failedJob.retryCount() >= failedJob.maxRetries()) {

            deadLetterQueue.moveToDeadLetter(
                    failedJob,
                    reason
            );

            return;
        }

        Job retryingJob =
                failedJob.withRetryAttempt(reason);

        retryingJob = jobRepository.save(retryingJob);
        JobMetrics.recordSafely(metrics::recordJobRetried);

        Duration backoff;

        try {
            backoff =
                    Objects.requireNonNull(
                            retryPolicy.computeBackoff(
                                    retryingJob
                            ),
                            "RetryPolicy returned null backoff"
                    );

            if (backoff.isNegative()) {
                throw new IllegalArgumentException(
                        "RetryPolicy returned negative backoff"
                );
            }

        } catch (RuntimeException e) {
            /*
             * The retry decision succeeded, but the policy could not
             * calculate a valid delay. Do not leave the job stranded
             * in RETRYING. Quarantine it instead.
             */
            deadLetterQueue.moveToDeadLetter(
                    retryingJob.withStatus(JobStatus.FAILED),
                    "Retry backoff calculation failed: "
                            + executionFailureMessage(e)
            );

            return;
        }

        scheduleRetry(
                retryingJob.id(),
                backoff
        );
    }

    private void scheduleRetry(
            JobId jobId,
            Duration backoff
    ) {
        if (retryExecutor == null
                || retryExecutor.isShutdown()) {

            /*
             * The worker is shutting down. Avoid losing the job.
             * Put it back immediately rather than leaving it in
             * RETRYING forever.
             */
            requeueRetry(jobId);
            return;
        }

        try {
            retryExecutor.schedule(
                    () -> requeueRetry(jobId),
                    backoff.toMillis(),
                    TimeUnit.MILLISECONDS
            );

        } catch (RejectedExecutionException e) {
            /*
             * The scheduler shut down between the check above and
             * schedule(). Safely fall back to immediate requeue.
             */
            requeueRetry(jobId);
        }
    }

    private void requeueRetry(JobId jobId) {
        try {
            Optional<Job> optionalJob =
                    jobRepository.findById(jobId);

            if (optionalJob.isEmpty()) {
                return;
            }

            Job retryingJob = optionalJob.get();

            /*
             * A retry task should only requeue a job that is still
             * waiting in RETRYING state.
             */
            if (retryingJob.status() != JobStatus.RETRYING) {
                return;
            }

            Job queuedJob =
                    retryingJob.withStatus(
                            JobStatus.QUEUED
                    );

            queuedJob = jobRepository.save(queuedJob);

            queue.enqueue(
                    queuedJob.id(),
                    config.queueName()
            );

        } catch (RuntimeException e) {
            /*
             * Do not allow one failed retry scheduling operation to
             * terminate the scheduler thread.
             */
        }
    }

    private String executionFailureMessage(
            Throwable throwable
    ) {
        String message = throwable.getMessage();

        if (message == null || message.isBlank()) {
            return throwable.getClass().getName();
        }

        return message;
    }

    private void sendHeartbeat() {
        if (status != WorkerStatus.RUNNING) {
            return;
        }

        try {
            workerRegistry.heartbeat(workerId);
        } catch (WorkerException e) {
            /*
             * Heartbeat failure must not terminate the worker.
             */
        }
    }

    private void cleanupAfterFailedStart() {
        if (acquisitionExecutor != null) {
            acquisitionExecutor.shutdownNow();
        }

        if (processingExecutor != null) {
            processingExecutor.shutdownNow();
        }

        if (retryExecutor != null) {
            retryExecutor.shutdownNow();
        }

        stopScheduledExecutor(heartbeatExecutor);
        stopScheduledExecutor(claimRenewalExecutor);

        try {
            workerRegistry.deregister(workerId);
        } catch (WorkerException ignored) {
            /*
             * Best-effort cleanup.
             */
        }
    }

    private void stopScheduledExecutor(ScheduledExecutorService executor) {
        if (executor == null) return;
        executor.shutdownNow();
        try {
            executor.awaitTermination(config.shutdownTimeout().toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }
}
