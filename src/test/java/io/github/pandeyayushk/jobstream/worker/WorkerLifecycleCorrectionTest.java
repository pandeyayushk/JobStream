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

class WorkerLifecycleCorrectionTest {
    @Test
    void heartbeatAndStoppingStatusRemainVisibleWhileJobsDrainThenDeregister() throws Exception {
        Job job = Job.create("drain", Payload.empty()).withStatus(JobStatus.QUEUED);
        CountDownLatch executionStarted = new CountDownLatch(1);
        CountDownLatch releaseExecution = new CountDownLatch(1);
        CountDownLatch stoppingRegistered = new CountDownLatch(1);
        CountDownLatch heartbeatDuringDrain = new CountDownLatch(1);
        AtomicInteger heartbeats = new AtomicInteger();
        AtomicInteger deregistrations = new AtomicInteger();
        AtomicReference<WorkerInfo> latest = new AtomicReference<>();
        AtomicReference<ScheduledThreadPoolExecutor> heartbeatExecutor = new AtomicReference<>();
        WorkerRegistry registry = new TestRegistry() {
            @Override public void register(WorkerInfo info) {
                latest.set(info);
                if (info.status() == WorkerStatus.STOPPING) stoppingRegistered.countDown();
            }
            @Override public void heartbeat(WorkerId id) {
                heartbeats.incrementAndGet();
                WorkerInfo observed = latest.get();
                if (observed != null && observed.status() == WorkerStatus.STOPPING) {
                    heartbeatDuringDrain.countDown();
                }
            }
            @Override public void deregister(WorkerId id) { deregistrations.incrementAndGet(); }
        };
        Worker worker = worker(job, registry, ignored -> {
            executionStarted.countDown();
            awaitIgnoringInterrupt(releaseExecution);
            return ExecutionResult.success();
        }, Duration.ofSeconds(2), false, () -> {
            ScheduledThreadPoolExecutor pool = new ScheduledThreadPoolExecutor(1);
            heartbeatExecutor.set(pool);
            return pool;
        }, threads -> new ScheduledThreadPoolExecutor(threads));

        worker.start();
        assertTrue(executionStarted.await(2, TimeUnit.SECONDS));
        Thread stopping = new Thread(worker::stop);
        stopping.start();
        try {
            assertTrue(stoppingRegistered.await(2, TimeUnit.SECONDS));
            assertEquals(WorkerStatus.STOPPING, latest.get().status());
            assertTrue(heartbeatDuringDrain.await(2, TimeUnit.SECONDS),
                    "periodic registry heartbeats should continue while the job drains");
        } finally {
            releaseExecution.countDown();
        }
        stopping.join(3000);

        assertFalse(stopping.isAlive());
        assertEquals(WorkerStatus.STOPPED, worker.status());
        assertEquals(1, deregistrations.get());
        assertTrue(heartbeatExecutor.get().isTerminated(), "heartbeat scheduling stops during final cleanup");
        assertTrue(heartbeats.get() >= 1);
    }

    @Test
    void shutdownTimeoutStopsHeartbeatsAndLeavesRegistrationForTtlExpiry() throws Exception {
        Job job = Job.create("timeout", Payload.empty()).withStatus(JobStatus.QUEUED);
        CountDownLatch executionStarted = new CountDownLatch(1);
        CountDownLatch releaseExecution = new CountDownLatch(1);
        AtomicInteger heartbeats = new AtomicInteger();
        AtomicInteger deregistrations = new AtomicInteger();
        AtomicReference<ScheduledThreadPoolExecutor> heartbeatExecutor = new AtomicReference<>();
        WorkerRegistry registry = new TestRegistry() {
            @Override public void heartbeat(WorkerId id) { heartbeats.incrementAndGet(); }
            @Override public void deregister(WorkerId id) { deregistrations.incrementAndGet(); }
        };
        Worker worker = worker(job, registry, ignored -> {
            executionStarted.countDown();
            awaitIgnoringInterrupt(releaseExecution);
            return ExecutionResult.success();
        }, Duration.ofMillis(150), false, () -> {
            ScheduledThreadPoolExecutor pool = new ScheduledThreadPoolExecutor(1);
            heartbeatExecutor.set(pool);
            return pool;
        }, threads -> new ScheduledThreadPoolExecutor(threads));

        worker.start();
        assertTrue(executionStarted.await(2, TimeUnit.SECONDS));
        worker.stop();
        int stoppedAt = heartbeats.get();
        assertTrue(heartbeatExecutor.get().awaitTermination(1, TimeUnit.SECONDS),
                "periodic heartbeat work should finish after timeout cleanup requests shutdown");
        assertEquals(0, deregistrations.get(), "timed-out worker remains until registry TTL expiry");
        assertEquals(WorkerStatus.STOPPED, worker.status());
        releaseExecution.countDown();
        assertEquals(stoppedAt, heartbeats.get(), "no heartbeat is sent after timeout cleanup");
    }

    @Test
    void fatalStartupErrorIsRethrownUnchangedAfterExecutorAndRegistryCleanup() {
        AssertionError fatal = new AssertionError("startup fatal");
        WorkerException cleanupFailure = new WorkerException("deregister failed");
        AtomicInteger registrations = new AtomicInteger();
        AtomicInteger deregistrations = new AtomicInteger();
        AtomicReference<ScheduledThreadPoolExecutor> heartbeatExecutor = new AtomicReference<>();
        WorkerRegistry registry = new TestRegistry() {
            @Override public void register(WorkerInfo info) { registrations.incrementAndGet(); }
            @Override public void deregister(WorkerId id) {
                deregistrations.incrementAndGet();
                throw cleanupFailure;
            }
        };
        Worker worker = worker(Job.create("startup", Payload.empty()), registry,
                ignored -> ExecutionResult.success(), Duration.ofSeconds(1), true, () -> {
                    ScheduledThreadPoolExecutor pool = new ScheduledThreadPoolExecutor(1);
                    heartbeatExecutor.set(pool);
                    return pool;
                }, threads -> { throw fatal; });

        AssertionError propagated = assertThrows(AssertionError.class, worker::start);

        assertSame(fatal, propagated);
        assertEquals(1, registrations.get());
        assertEquals(1, deregistrations.get());
        assertEquals(WorkerStatus.STOPPED, worker.status());
        assertTrue(heartbeatExecutor.get().isTerminated());
        assertTrue(List.of(propagated.getSuppressed()).contains(cleanupFailure));
    }

    private static Worker worker(Job job, WorkerRegistry registry, JobExecutor executor, Duration shutdown,
            boolean claimsEnabled,
            java.util.function.Supplier<java.util.concurrent.ScheduledExecutorService> heartbeatFactory,
            java.util.function.IntFunction<java.util.concurrent.ScheduledExecutorService> renewalFactory) {
        JobRepository repository = new JobRepository() {
            @Override public Job save(Job value) { return value; }
            @Override public Optional<Job> findById(JobId id) { return Optional.of(job); }
            @Override public boolean delete(JobId id) { return false; }
            @Override public List<Job> findByStatus(JobStatus status) { return List.of(); }
            @Override public boolean exists(JobId id) { return true; }
        };
        JobQueue queue = new JobQueue() {
            private boolean returned;
            @Override public synchronized Optional<JobId> dequeueNonBlocking(String name) {
                if (returned) return Optional.empty();
                returned = true;
                return Optional.of(job.id());
            }
            @Override public void enqueue(JobId id, String name) { }
            @Override public Optional<JobId> dequeue(String name, Duration timeout) { return dequeueNonBlocking(name); }
            @Override public long size(String name) { return returned ? 0 : 1; }
            @Override public List<JobId> peek(String name, int count) { return List.of(); }
        };
        ExecutorRegistry executors = new ExecutorRegistry() {
            @Override public void register(String type, JobExecutor value) { }
            @Override public Optional<JobExecutor> get(String type) { return Optional.of(executor); }
            @Override public boolean hasExecutor(String type) { return true; }
        };
        WorkerConfig config = new WorkerConfig("default", 1, Duration.ofMillis(25), Duration.ofSeconds(2), shutdown);
        return new Worker(WorkerId.generate(), queue, repository, registry, executors, new NoRetryPolicy(),
                new NoOpDeadLetterQueue(), config, io.github.pandeyayushk.jobstream.metrics.JobMetrics.noop(),
                claimsEnabled ? new TestClaimStore() : null, heartbeatFactory, renewalFactory);
    }

    private static void awaitIgnoringInterrupt(CountDownLatch latch) {
        boolean interrupted = false;
        while (true) {
            try { latch.await(); break; }
            catch (InterruptedException ignored) { interrupted = true; }
        }
        if (interrupted) Thread.currentThread().interrupt();
    }

    private static class TestRegistry implements WorkerRegistry {
        @Override public void register(WorkerInfo info) { }
        @Override public void heartbeat(WorkerId id) { }
        @Override public void deregister(WorkerId id) { }
        @Override public List<WorkerInfo> listActiveWorkers() { return List.of(); }
        @Override public Optional<WorkerInfo> getWorker(WorkerId id) { return Optional.empty(); }
    }

    private static final class TestClaimStore implements JobClaimStore {
        @Override public Optional<JobClaim> claimNext(String queue, String worker, Duration lease) { return Optional.empty(); }
        @Override public boolean renew(JobClaim claim, Duration lease) { return true; }
        @Override public void complete(JobClaim claim, Job completed) { }
        @Override public void retry(JobClaim claim, Job retrying, Instant dueAt) { }
        @Override public void deadLetter(JobClaim claim, Job dead) { }
        @Override public int recoverExpired(int limit) { return 0; }
    }
}
