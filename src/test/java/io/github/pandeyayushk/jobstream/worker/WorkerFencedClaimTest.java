package io.github.pandeyayushk.jobstream.worker;

import io.github.pandeyayushk.jobstream.executor.ExecutionResult;
import io.github.pandeyayushk.jobstream.executor.ExecutorRegistry;
import io.github.pandeyayushk.jobstream.executor.JobExecutor;
import io.github.pandeyayushk.jobstream.job.Job;
import io.github.pandeyayushk.jobstream.job.JobId;
import io.github.pandeyayushk.jobstream.job.JobStatus;
import io.github.pandeyayushk.jobstream.payload.Payload;
import io.github.pandeyayushk.jobstream.persistence.JobRepository;
import io.github.pandeyayushk.jobstream.queue.JobQueue;
import io.github.pandeyayushk.jobstream.retry.NoOpDeadLetterQueue;
import io.github.pandeyayushk.jobstream.retry.NoRetryPolicy;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class WorkerFencedClaimTest {
    @Test
    void lostLeaseStopsRenewalAndPreventsExecutionResultDisposition() throws Exception {
        verifyOutcomeFencing(false, 0);
    }

    @Test
    void longExecutionRenewsLeaseAndCommitsCompletion() throws Exception {
        verifyOutcomeFencing(true, 1);
    }

    @Test
    void registryHeartbeatCannotSerializeConcurrentClaimRenewalsAndBothExecutorsClose() throws Exception {
        List<JobClaim> offered = List.of(newClaim(), newClaim());
        FakeClaimStore claims = new FakeClaimStore(offered, true);
        CountDownLatch heartbeatEntered = new CountDownLatch(1);
        CountDownLatch releaseHeartbeat = new CountDownLatch(1);
        CountDownLatch executionStarted = new CountDownLatch(2);
        CountDownLatch finishExecution = new CountDownLatch(1);
        CountDownLatch renewalsEntered = new CountDownLatch(2);
        CountDownLatch releaseRenewals = new CountDownLatch(1);
        AtomicReference<ScheduledThreadPoolExecutor> heartbeatPool = new AtomicReference<>();
        AtomicReference<ScheduledThreadPoolExecutor> renewalPool = new AtomicReference<>();
        WorkerRegistry registry = new WorkerRegistry() {
            @Override public void register(WorkerInfo info) { }
            @Override public void heartbeat(WorkerId workerId) {
                heartbeatEntered.countDown();
                await(releaseHeartbeat);
            }
            @Override public void deregister(WorkerId workerId) { }
            @Override public List<WorkerInfo> listActiveWorkers() { return List.of(); }
            @Override public Optional<WorkerInfo> getWorker(WorkerId workerId) { return Optional.empty(); }
        };
        ExecutorRegistry executors = executorRegistry(job -> {
            executionStarted.countDown();
            await(finishExecution);
            return ExecutionResult.success();
        });
        claims.renewEntered = renewalsEntered;
        claims.releaseRenewals = releaseRenewals;
        Worker worker = new Worker(WorkerId.generate(), new EmptyQueue(), new EmptyRepository(), registry, executors,
                new NoRetryPolicy(), new NoOpDeadLetterQueue(), workerConfig(2),
                io.github.pandeyayushk.jobstream.metrics.JobMetrics.noop(), claims,
                () -> scheduledPool(heartbeatPool), threads -> scheduledPool(threads, renewalPool));

        worker.start();
        try {
            assertTrue(heartbeatEntered.await(2, TimeUnit.SECONDS));
            assertTrue(executionStarted.await(2, TimeUnit.SECONDS));
            assertTrue(renewalsEntered.await(2, TimeUnit.SECONDS),
                    "both claim renewals should run while registry heartbeat is blocked");
            assertNotSame(heartbeatPool.get(), renewalPool.get());
            assertEquals(2, renewalPool.get().getCorePoolSize());
        } finally {
            releaseHeartbeat.countDown();
            releaseRenewals.countDown();
            finishExecution.countDown();
        }
        assertTrue(claims.completed.await(2, TimeUnit.SECONDS));
        awaitQueueEmpty(renewalPool.get());
        worker.stop();
        assertTrue(heartbeatPool.get().isTerminated());
        assertTrue(renewalPool.get().isTerminated());
    }

    @Test
    void fatalExecutorErrorDoesNotBecomeRetryOrDeadLetterOutcome() throws Exception {
        JobClaim claim = newClaim();
        FakeClaimStore claims = new FakeClaimStore(claim, true);
        CountDownLatch executionFinished = new CountDownLatch(1);
        ExecutorRegistry executors = executorRegistry(job -> {
            try { throw new AssertionError("fatal test error"); }
            finally { executionFinished.countDown(); }
        });
        Worker worker = new Worker(WorkerId.generate(), new EmptyQueue(), new EmptyRepository(), new TestRegistry(),
                executors, new NoRetryPolicy(), new NoOpDeadLetterQueue(), workerConfig(1),
                io.github.pandeyayushk.jobstream.metrics.JobMetrics.noop(), claims);
        worker.start();
        assertTrue(executionFinished.await(2, TimeUnit.SECONDS));
        worker.stop();
        assertEquals(0, claims.completions.get());
        assertEquals(0, claims.dispositions.get());
    }

    private static void verifyOutcomeFencing(boolean renewalSucceeds, int expectedCompletions) throws Exception {
        Job processing = Job.create("test", Payload.empty())
                .withStatus(JobStatus.QUEUED).withStatus(JobStatus.PROCESSING);
        JobClaim claim = new JobClaim(processing, "source-q", "worker", "token", 1,
                Instant.now().plusSeconds(2));
        FakeClaimStore claims = new FakeClaimStore(claim, renewalSucceeds);
        AtomicReference<ScheduledThreadPoolExecutor> renewalPool = new AtomicReference<>();
        CountDownLatch executorStarted = new CountDownLatch(1);
        CountDownLatch finishExecution = new CountDownLatch(1);
        CountDownLatch executionFinished = new CountDownLatch(1);
        JobQueue queue = new EmptyQueue();
        ExecutorRegistry executors = new ExecutorRegistry() {
            @Override public void register(String type, JobExecutor executor) { }
            @Override public Optional<JobExecutor> get(String type) {
                return Optional.of(job -> {
                    executorStarted.countDown();
                    try { finishExecution.await(); }
                    catch (InterruptedException e) { Thread.currentThread().interrupt(); return ExecutionResult.failure(e); }
                    finally { executionFinished.countDown(); }
                    return ExecutionResult.success();
                });
            }
            @Override public boolean hasExecutor(String type) { return true; }
        };
        WorkerRegistry registry = new WorkerRegistry() {
            @Override public void register(WorkerInfo info) { }
            @Override public void heartbeat(WorkerId workerId) { }
            @Override public void deregister(WorkerId workerId) { }
            @Override public List<WorkerInfo> listActiveWorkers() { return List.of(); }
            @Override public Optional<WorkerInfo> getWorker(WorkerId workerId) { return Optional.empty(); }
        };
        Worker worker = new Worker(WorkerId.generate(), queue, new EmptyRepository(), registry, executors,
                new NoRetryPolicy(), new NoOpDeadLetterQueue(),
                new WorkerConfig("source-q", 1, Duration.ofMillis(100), Duration.ofSeconds(2),
                        Duration.ofSeconds(2), Duration.ofMillis(500), Duration.ofMillis(10)),
                io.github.pandeyayushk.jobstream.metrics.JobMetrics.noop(), claims,
                () -> scheduledPool(new AtomicReference<>()), threads -> scheduledPool(threads, renewalPool));
        worker.start();
        try {
            assertTrue(executorStarted.await(2, TimeUnit.SECONDS));
            assertTrue(claims.renewAttempted.await(2, TimeUnit.SECONDS));
            if (!renewalSucceeds) awaitCompletedTasks(renewalPool.get(), 1);
        } finally {
            finishExecution.countDown();
        }
        assertTrue(executionFinished.await(2, TimeUnit.SECONDS));
        awaitQueueEmpty(renewalPool.get());
        worker.stop();
        assertEquals(expectedCompletions, claims.completions.get());
        if (!renewalSucceeds) assertEquals(1, claims.renewals.get());
        assertTrue(renewalPool.get().isTerminated());
    }

    private static JobClaim newClaim() {
        Job processing = Job.create("test", Payload.empty())
                .withStatus(JobStatus.QUEUED).withStatus(JobStatus.PROCESSING);
        return new JobClaim(processing, "source-q", "worker", "token-" + processing.id(), 1,
                Instant.now().plusSeconds(2));
    }

    private static WorkerConfig workerConfig(int concurrency) {
        return new WorkerConfig("source-q", concurrency, Duration.ofMillis(10), Duration.ofSeconds(2),
                Duration.ofSeconds(2), Duration.ofMillis(500), Duration.ofMillis(10));
    }

    private static ExecutorRegistry executorRegistry(JobExecutor executor) {
        return new ExecutorRegistry() {
            @Override public void register(String type, JobExecutor ignored) { }
            @Override public Optional<JobExecutor> get(String type) { return Optional.of(executor); }
            @Override public boolean hasExecutor(String type) { return true; }
        };
    }

    private static ScheduledThreadPoolExecutor scheduledPool(AtomicReference<ScheduledThreadPoolExecutor> ref) {
        return scheduledPool(1, ref);
    }

    private static ScheduledThreadPoolExecutor scheduledPool(int threads,
            AtomicReference<ScheduledThreadPoolExecutor> ref) {
        ScheduledThreadPoolExecutor pool = new ScheduledThreadPoolExecutor(threads);
        pool.setRemoveOnCancelPolicy(true);
        ref.set(pool);
        return pool;
    }

    private static void await(CountDownLatch latch) {
        try { latch.await(); }
        catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); }
    }

    private static void awaitQueueEmpty(ScheduledThreadPoolExecutor pool) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (!pool.getQueue().isEmpty() && System.nanoTime() < deadline) Thread.yield();
        assertTrue(pool.getQueue().isEmpty(), "periodic lease renewal should be cancelled after the Job ends");
    }

    private static void awaitCompletedTasks(ScheduledThreadPoolExecutor pool, long expected) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (pool.getCompletedTaskCount() < expected && System.nanoTime() < deadline) Thread.yield();
        assertTrue(pool.getCompletedTaskCount() >= expected,
                "lease renewal task did not finish processing the ownership loss");
    }

    private static final class FakeClaimStore implements JobClaimStore {
        private final List<JobClaim> offered;
        private final boolean renewalSucceeds;
        private final CountDownLatch renewAttempted = new CountDownLatch(1);
        private final AtomicInteger renewals = new AtomicInteger();
        private final AtomicInteger completions = new AtomicInteger();
        private final AtomicInteger dispositions = new AtomicInteger();
        private final CountDownLatch completed = new CountDownLatch(2);
        private CountDownLatch renewEntered = new CountDownLatch(1);
        private CountDownLatch releaseRenewals = new CountDownLatch(0);
        private final AtomicInteger claimIndex = new AtomicInteger();

        private FakeClaimStore(JobClaim claim, boolean renewalSucceeds) {
            this(List.of(claim), renewalSucceeds);
        }
        private FakeClaimStore(List<JobClaim> claims, boolean renewalSucceeds) {
            this.offered = claims;
            this.renewalSucceeds = renewalSucceeds;
        }
        @Override public Optional<JobClaim> claimNext(String queue, String workerId, Duration lease) {
            int index = claimIndex.getAndIncrement();
            return index < offered.size() ? Optional.of(offered.get(index)) : Optional.empty();
        }
        @Override public boolean renew(JobClaim claim, Duration lease) {
            renewals.incrementAndGet(); renewAttempted.countDown(); renewEntered.countDown();
            await(releaseRenewals);
            return renewalSucceeds;
        }
        @Override public void complete(JobClaim claim, Job completed) { completions.incrementAndGet(); this.completed.countDown(); }
        @Override public void retry(JobClaim claim, Job retrying, Instant dueAt) { dispositions.incrementAndGet(); }
        @Override public void deadLetter(JobClaim claim, Job dead) { dispositions.incrementAndGet(); }
        @Override public int recoverExpired(int limit) { return 0; }
    }

    private static final class EmptyQueue implements JobQueue {
        @Override public void enqueue(JobId id, String queue) { }
        @Override public Optional<JobId> dequeue(String queue, Duration timeout) { return Optional.empty(); }
        @Override public Optional<JobId> dequeueNonBlocking(String queue) { return Optional.empty(); }
        @Override public long size(String queue) { return 0; }
        @Override public List<JobId> peek(String queue, int count) { return List.of(); }
    }

    private static final class EmptyRepository implements JobRepository {
        @Override public Job save(Job job) { return job; }
        @Override public Optional<Job> findById(JobId id) { return Optional.empty(); }
        @Override public boolean delete(JobId id) { return false; }
        @Override public List<Job> findByStatus(JobStatus status) { return List.of(); }
        @Override public boolean exists(JobId id) { return false; }
    }

    private static final class TestRegistry implements WorkerRegistry {
        @Override public void register(WorkerInfo info) { }
        @Override public void heartbeat(WorkerId workerId) { }
        @Override public void deregister(WorkerId workerId) { }
        @Override public List<WorkerInfo> listActiveWorkers() { return List.of(); }
        @Override public Optional<WorkerInfo> getWorker(WorkerId workerId) { return Optional.empty(); }
    }
}
