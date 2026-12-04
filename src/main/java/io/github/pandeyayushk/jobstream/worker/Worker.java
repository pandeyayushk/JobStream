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
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicBoolean;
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

    private final ConcurrentMap<JobId, ClaimExecution> activeClaims = new ConcurrentHashMap<>();
    private final Object settlementMonitor = new Object();
    private int activeSettlements;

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
                config, metrics, claimStore,
                () -> Executors.newSingleThreadScheduledExecutor(
                        daemonThreadFactory("jobstream-worker-" + workerId + "-heartbeat")),
                threads -> Executors.newScheduledThreadPool(threads,
                        daemonThreadFactory("jobstream-worker-" + workerId + "-lease-renewal")));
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

    /** True only while the Worker lifecycle and its required background executors are live. */
    public boolean runtimeOperational() {
        if (status != WorkerStatus.RUNNING) return false;
        return isActive(processingExecutor) && isActive(acquisitionExecutor)
                && isActive(heartbeatExecutor) && isActive(retryExecutor)
                && (claimStore == null || isActive(claimRenewalExecutor));
    }

    private static boolean isActive(ExecutorService executor) {
        return executor != null && !executor.isShutdown() && !executor.isTerminated();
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

            processingExecutor = Executors.newFixedThreadPool(config.concurrency(),
                    daemonThreadFactory("jobstream-worker-" + workerId + "-process"));

            acquisitionExecutor = Executors.newSingleThreadExecutor(
                    daemonThreadFactory("jobstream-worker-" + workerId + "-acquire"));

            heartbeatExecutor = Objects.requireNonNull(heartbeatExecutorFactory.get());

            if (claimStore != null) {
                // Renewals are isolated from registry heartbeats and have a fixed thread bound
                // equal to maximum simultaneous claims.
                claimRenewalExecutor = Objects.requireNonNull(
                        claimRenewalExecutorFactory.apply(config.concurrency()));
            }

            retryExecutor = Executors.newScheduledThreadPool(Math.max(1, config.concurrency()),
                    daemonThreadFactory("jobstream-worker-" + workerId + "-retry"));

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
            cleanupAfterFailedStart(e);
            status = WorkerStatus.STOPPED;

            throw new WorkerException("Failed to start worker", e);
        } catch (Error fatal) {
            cleanupAfterFailedStart(fatal);
            status = WorkerStatus.STOPPED;
            throw fatal;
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
        WorkerException shutdownFailure = null;
        try {
            workerRegistry.register(new WorkerInfo(workerId, WorkerStatus.STOPPING, startedAt));
        } catch (WorkerException failure) {
            // Preserve the failure for the caller, but continue draining while heartbeats remain active.
            shutdownFailure = failure;
        }
        long deadline = deadlineAfter(config.shutdownTimeout());
        AtomicBoolean interrupted = new AtomicBoolean();

        // The status change prevents another claim; graceful executor shutdown lets any Redis
        // claim operation already in flight finish without interruption.
        if (acquisitionExecutor != null) {
            acquisitionExecutor.shutdown();
            awaitUntil(acquisitionExecutor, deadline, interrupted);
        }

        // All work already submitted is allowed to settle against Redis until the same deadline.
        if (processingExecutor != null) {
            processingExecutor.shutdown();
            awaitUntil(processingExecutor, deadline, interrupted);
        }

        boolean drained = processingExecutor == null || processingExecutor.isTerminated();
        if (!drained || interrupted.get()) {
            abandonActiveClaims();
            if (claimStore == null && processingExecutor != null) processingExecutor.shutdownNow();
        }

        // Retry timers belong to the legacy non-claim path. Cancel pending timers on stop.
        if (retryExecutor != null) {
            retryExecutor.shutdownNow();
        }

        // shutdown() cancels future periodic invocations but does not interrupt a Redis command
        // that is currently running. Composition waits for these Redis users before closing.
        shutdownScheduledExecutor(heartbeatExecutor);
        shutdownScheduledExecutor(claimRenewalExecutor);
        awaitUntil(heartbeatExecutor, deadline, interrupted);
        awaitUntil(claimRenewalExecutor, deadline, interrupted);

        if (!interrupted.get() && remainingNanos(deadline) > 0
                && (acquisitionExecutor == null || acquisitionExecutor.isTerminated())
                && activeSettlementCount() == 0) {
            try {
                workerRegistry.deregister(workerId);
            } catch (WorkerException e) {
                if (shutdownFailure == null) shutdownFailure = e;
                else shutdownFailure.addSuppressed(e);
            }
        }

        status = WorkerStatus.STOPPED;
        if (interrupted.get()) Thread.currentThread().interrupt();
        if (shutdownFailure != null) throw shutdownFailure;
    }

    private void abandonActiveClaims() {
        for (ClaimExecution execution : activeClaims.values()) execution.abandon();
    }

    private static void shutdownScheduledExecutor(ScheduledExecutorService executor) {
        if (executor != null) executor.shutdown();
    }

    private static long deadlineAfter(Duration timeout) {
        long nanos = timeout.toNanos();
        long now = System.nanoTime();
        try { return Math.addExact(now, nanos); }
        catch (ArithmeticException overflow) { return Long.MAX_VALUE; }
    }

    private static long remainingNanos(long deadline) {
        return Math.max(0, deadline - System.nanoTime());
    }

    private static void awaitUntil(ExecutorService executor, long deadline, AtomicBoolean interrupted) {
        if (executor == null || executor.isTerminated() || interrupted.get()) return;
        try {
            executor.awaitTermination(remainingNanos(deadline), TimeUnit.NANOSECONDS);
        } catch (InterruptedException e) {
            interrupted.set(true);
        }
    }

    private int activeSettlementCount() {
        synchronized (settlementMonitor) { return activeSettlements; }
    }

    int activeClaimCountForTesting() {
        return activeClaims.size();
    }

    /** True when no executor can still use the borrowed Redis client. */
    public boolean redisUsersTerminated() {
        return isTerminated(acquisitionExecutor) && isTerminated(heartbeatExecutor)
                && isTerminated(claimRenewalExecutor) && activeSettlementCount() == 0;
    }

    /** Wait for bounded Redis commands and their owning executors before the composition closes Redis. */
    public void awaitRedisUsersTerminated() {
        awaitTerminationUnbounded(acquisitionExecutor);
        awaitTerminationUnbounded(heartbeatExecutor);
        awaitTerminationUnbounded(claimRenewalExecutor);
        synchronized (settlementMonitor) {
            while (activeSettlements > 0) {
                try { settlementMonitor.wait(); }
                catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); return; }
            }
        }
    }

    private static boolean isTerminated(ExecutorService executor) {
        return executor == null || executor.isTerminated();
    }

    private static void awaitTerminationUnbounded(ExecutorService executor) {
        if (executor == null) return;
        boolean interrupted = false;
        while (!executor.isTerminated()) {
            try { executor.awaitTermination(1, TimeUnit.DAYS); }
            catch (InterruptedException e) { interrupted = true; }
        }
        if (interrupted) Thread.currentThread().interrupt();
    }

    private static ThreadFactory daemonThreadFactory(String prefix) {
        java.util.concurrent.atomic.AtomicInteger sequence = new java.util.concurrent.atomic.AtomicInteger();
        return task -> {
            Thread thread = new Thread(task, prefix + "-" + sequence.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        };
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
                    ClaimExecution execution = new ClaimExecution();
                    activeClaims.put(claim.get().job().id(), execution);
                    try {
                        processingExecutor.submit(() -> processClaim(claim.get(), execution));
                        permitAcquired = false;
                    } catch (RejectedExecutionException rejected) {
                        execution.abandon();
                        activeClaims.remove(claim.get().job().id(), execution);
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

    private void processClaim(JobClaim claim, ClaimExecution execution) {
        java.util.concurrent.ScheduledFuture<?> renewal = null;
        execution.thread = Thread.currentThread();
        try {
            if (execution.ownershipLost()) return;
            renewal = claimRenewalExecutor.scheduleAtFixedRate(() -> {
                try {
                    if (!claimStore.renew(claim, config.claimLease())) {
                        execution.loseOwnership();
                    }
                } catch (RuntimeException unavailable) {
                    // A failed renewal is fail-closed: no outcome is committed unless Redis
                    // confirms that this token still owns an unexpired claim.
                    execution.loseOwnership();
                }
            }, config.claimRenewInterval().toMillis(), config.claimRenewInterval().toMillis(), TimeUnit.MILLISECONDS);
            execution.renewal = renewal;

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
            if (execution.ownershipLost()) return;
            if (failure == null) {
                Job completed = processing.withStatus(JobStatus.COMPLETED)
                        .withRevision(Math.addExact(processing.revision(), 1));
                if (!beginSettlement(execution)) return;
                try {
                    claimStore.complete(claim, completed);
                    JobMetrics.recordSafely(metrics::recordJobCompleted);
                } finally {
                    endSettlement(execution);
                }
                return;
            }
            disposeClaimFailure(claim, failure, execution);
        } catch (RuntimeException ignored) {
            // Ownership conflicts and Redis failures must never be converted into a second
            // failure disposition. The durable claim is recovered after its lease expires.
        } finally {
            if (renewal != null) renewal.cancel(false);
            execution.thread = null;
            activeClaims.remove(claim.job().id(), execution);
            processingPermits.release();
        }
    }

    private boolean beginSettlement(ClaimExecution execution) {
        synchronized (execution) {
            if (execution.ownershipLost) return false;
            execution.settling = true;
            synchronized (settlementMonitor) { activeSettlements++; }
            return true;
        }
    }

    private void endSettlement(ClaimExecution execution) {
        synchronized (execution) { execution.settling = false; }
        synchronized (settlementMonitor) {
            activeSettlements--;
            settlementMonitor.notifyAll();
        }
    }

    private void disposeClaimFailure(JobClaim claim, Throwable failure, ClaimExecution execution) {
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
                if (!beginSettlement(execution)) return;
                try {
                    claimStore.retry(claim, Objects.requireNonNull(retrying), Objects.requireNonNull(due));
                    JobMetrics.recordSafely(metrics::recordJobFailed);
                    JobMetrics.recordSafely(metrics::recordJobRetried);
                } finally {
                    endSettlement(execution);
                }
                return;
            }
        }
        Job dead = failed.withMetadata("failure.reason", reason)
                .withStatus(JobStatus.DEAD)
                .withRevision(Math.addExact(processing.revision(), 1));
        if (!beginSettlement(execution)) return;
        try {
            claimStore.deadLetter(claim, dead);
            JobMetrics.recordSafely(metrics::recordJobFailed);
            JobMetrics.recordSafely(metrics::recordJobMovedToDlq);
        } finally {
            endSettlement(execution);
        }
    }

    private final class ClaimExecution {
        private boolean ownershipLost;
        private boolean settling;
        private volatile Thread thread;
        private volatile java.util.concurrent.ScheduledFuture<?> renewal;

        private synchronized boolean ownershipLost() { return ownershipLost; }

        private synchronized void loseOwnership() {
            ownershipLost = true;
            java.util.concurrent.ScheduledFuture<?> task = renewal;
            if (task != null) task.cancel(false);
        }

        private synchronized void abandon() {
            ownershipLost = true;
            java.util.concurrent.ScheduledFuture<?> task = renewal;
            if (task != null) task.cancel(false);
            if (!settling && thread != null) thread.interrupt();
        }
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
        if (status != WorkerStatus.RUNNING && status != WorkerStatus.STOPPING) {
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

    private void cleanupAfterFailedStart(Throwable startupFailure) {
        cleanup(startupFailure, () -> { if (acquisitionExecutor != null) acquisitionExecutor.shutdownNow(); });
        cleanup(startupFailure, () -> { if (processingExecutor != null) processingExecutor.shutdownNow(); });
        cleanup(startupFailure, () -> { if (retryExecutor != null) retryExecutor.shutdownNow(); });
        cleanup(startupFailure, () -> stopScheduledExecutor(heartbeatExecutor));
        cleanup(startupFailure, () -> stopScheduledExecutor(claimRenewalExecutor));
        cleanup(startupFailure, () -> workerRegistry.deregister(workerId));
    }

    private static void cleanup(Throwable startupFailure, Runnable action) {
        try {
            action.run();
        } catch (RuntimeException | Error cleanupFailure) {
            if (cleanupFailure != startupFailure) startupFailure.addSuppressed(cleanupFailure);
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
