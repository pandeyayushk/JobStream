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

class WorkerShutdownDeadlineTest {
    @Test
    void oneGlobalDeadlineStopsRenewalAndInterruptsUnfinishedWorkCooperatively() throws Exception {
        Job job = Job.create("shutdown", Payload.empty()).withStatus(JobStatus.QUEUED)
                .withStatus(JobStatus.PROCESSING);
        JobClaim claim = new JobClaim(job, "default", "worker", "token", 1, Instant.now().plusSeconds(5));
        CountDownLatch executorStarted = new CountDownLatch(1);
        CountDownLatch executionInterrupted = new CountDownLatch(1);
        CountDownLatch releaseExecution = new CountDownLatch(1);
        CountDownLatch executionReturned = new CountDownLatch(1);
        CountDownLatch acquisitionBlocked = new CountDownLatch(1);
        CountDownLatch releaseAcquisition = new CountDownLatch(1);
        AtomicInteger claims = new AtomicInteger();
        AtomicInteger renewals = new AtomicInteger();
        AtomicInteger outcomes = new AtomicInteger();
        AtomicReference<ScheduledThreadPoolExecutor> renewPool = new AtomicReference<>();
        JobClaimStore claimStore = new JobClaimStore() {
            @Override public Optional<JobClaim> claimNext(String queue, String workerId, Duration lease) {
                if (claims.getAndIncrement() == 0) return Optional.of(claim);
                acquisitionBlocked.countDown();
                awaitIgnoringInterrupt(releaseAcquisition);
                return Optional.empty();
            }
            @Override public boolean renew(JobClaim ignored, Duration lease) { renewals.incrementAndGet(); return true; }
            @Override public void complete(JobClaim ignored, Job completed) { outcomes.incrementAndGet(); }
            @Override public void retry(JobClaim ignored, Job retrying, Instant dueAt) { outcomes.incrementAndGet(); }
            @Override public void deadLetter(JobClaim ignored, Job dead) { outcomes.incrementAndGet(); }
            @Override public int recoverExpired(int limit) { return 0; }
        };
        ExecutorRegistry executors = new ExecutorRegistry() {
            @Override public void register(String type, JobExecutor executor) { }
            @Override public Optional<JobExecutor> get(String type) {
                return Optional.of(ignored -> {
                    executorStarted.countDown();
                    boolean interrupted = false;
                    try {
                        while (true) {
                            try { releaseExecution.await(); break; }
                            catch (InterruptedException ignoredInterrupt) {
                                interrupted = true;
                                executionInterrupted.countDown();
                            }
                        }
                    } finally {
                        if (interrupted) Thread.currentThread().interrupt();
                        executionReturned.countDown();
                    }
                    return ExecutionResult.success();
                });
            }
            @Override public boolean hasExecutor(String type) { return true; }
        };
        WorkerConfig config = new WorkerConfig("default", 2, Duration.ofMillis(50), Duration.ofSeconds(2),
                Duration.ofMillis(250), Duration.ofSeconds(1), Duration.ofMillis(50));
        Worker worker = new Worker(WorkerId.generate(), new EmptyQueue(), new EmptyRepository(), new EmptyRegistry(),
                executors, new NoRetryPolicy(), new NoOpDeadLetterQueue(), config,
                io.github.pandeyayushk.jobstream.metrics.JobMetrics.noop(), claimStore,
                () -> new ScheduledThreadPoolExecutor(1), threads -> {
                    ScheduledThreadPoolExecutor pool = new ScheduledThreadPoolExecutor(threads);
                    pool.setRemoveOnCancelPolicy(true);
                    renewPool.set(pool);
                    return pool;
                });

        worker.start();
        assertTrue(executorStarted.await(2, TimeUnit.SECONDS));
        assertTrue(acquisitionBlocked.await(2, TimeUnit.SECONDS));
        long startedAt = System.nanoTime();
        worker.stop();
        long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt);
        assertTrue(elapsedMillis < 500, "shutdown stages must share one 250 ms deadline");
        assertTrue(executionInterrupted.await(1, TimeUnit.SECONDS));
        assertTrue(renewPool.get().isShutdown());
        assertEquals(0, outcomes.get(), "unfinished claim must not receive a synthetic outcome");

        int renewalsAtShutdown = renewals.get();
        assertTrue(renewPool.get().awaitTermination(1, TimeUnit.SECONDS));
        assertEquals(renewalsAtShutdown, renewals.get(), "no claim renewal may run after the deadline");

        releaseAcquisition.countDown();
        releaseExecution.countDown();
        assertTrue(executionReturned.await(1, TimeUnit.SECONDS));
        long taskDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
        while (worker.activeClaimCountForTesting() != 0 && System.nanoTime() < taskDeadline) Thread.yield();
        assertEquals(0, outcomes.get());
    }

    private static void awaitIgnoringInterrupt(CountDownLatch latch) {
        boolean interrupted = false;
        while (true) {
            try { latch.await(); break; }
            catch (InterruptedException ignored) { interrupted = true; }
        }
        if (interrupted) Thread.currentThread().interrupt();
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

    private static final class EmptyRegistry implements WorkerRegistry {
        @Override public void register(WorkerInfo info) { }
        @Override public void heartbeat(WorkerId workerId) { }
        @Override public void deregister(WorkerId workerId) { }
        @Override public List<WorkerInfo> listActiveWorkers() { return List.of(); }
        @Override public Optional<WorkerInfo> getWorker(WorkerId workerId) { return Optional.empty(); }
    }
}
