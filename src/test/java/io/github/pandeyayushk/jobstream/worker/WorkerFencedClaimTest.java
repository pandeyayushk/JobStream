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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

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

    private static void verifyOutcomeFencing(boolean renewalSucceeds, int expectedCompletions) throws Exception {
        Job processing = Job.create("test", Payload.empty())
                .withStatus(JobStatus.QUEUED).withStatus(JobStatus.PROCESSING);
        JobClaim claim = new JobClaim(processing, "source-q", "worker", "token", 1,
                Instant.now().plusSeconds(2));
        FakeClaimStore claims = new FakeClaimStore(claim, renewalSucceeds);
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
                io.github.pandeyayushk.jobstream.metrics.JobMetrics.noop(), claims);
        worker.start();
        try {
            assertTrue(executorStarted.await(2, TimeUnit.SECONDS));
            assertTrue(claims.renewAttempted.await(2, TimeUnit.SECONDS));
        } finally {
            finishExecution.countDown();
        }
        assertTrue(executionFinished.await(2, TimeUnit.SECONDS));
        worker.stop();
        assertEquals(expectedCompletions, claims.completions.get());
        if (!renewalSucceeds) assertEquals(1, claims.renewals.get());
    }

    private static final class FakeClaimStore implements JobClaimStore {
        private final JobClaim claim;
        private final boolean renewalSucceeds;
        private final CountDownLatch renewAttempted = new CountDownLatch(1);
        private final AtomicInteger renewals = new AtomicInteger();
        private final AtomicInteger completions = new AtomicInteger();
        private final java.util.concurrent.atomic.AtomicBoolean offered = new java.util.concurrent.atomic.AtomicBoolean();

        private FakeClaimStore(JobClaim claim, boolean renewalSucceeds) {
            this.claim = claim;
            this.renewalSucceeds = renewalSucceeds;
        }
        @Override public Optional<JobClaim> claimNext(String queue, String workerId, Duration lease) {
            return offered.compareAndSet(false, true) ? Optional.of(claim) : Optional.empty();
        }
        @Override public boolean renew(JobClaim claim, Duration lease) {
            renewals.incrementAndGet(); renewAttempted.countDown(); return renewalSucceeds;
        }
        @Override public void complete(JobClaim claim, Job completed) { completions.incrementAndGet(); }
        @Override public void retry(JobClaim claim, Job retrying, Instant dueAt) { fail("unexpected retry"); }
        @Override public void deadLetter(JobClaim claim, Job dead) { fail("unexpected dead-letter"); }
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
}
