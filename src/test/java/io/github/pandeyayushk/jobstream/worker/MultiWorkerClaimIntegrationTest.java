package io.github.pandeyayushk.jobstream.worker;

import io.github.pandeyayushk.jobstream.executor.ExecutionResult;
import io.github.pandeyayushk.jobstream.executor.ExecutorRegistry;
import io.github.pandeyayushk.jobstream.executor.JobExecutor;
import io.github.pandeyayushk.jobstream.job.Job;
import io.github.pandeyayushk.jobstream.job.JobId;
import io.github.pandeyayushk.jobstream.job.JobStatus;
import io.github.pandeyayushk.jobstream.payload.Payload;
import io.github.pandeyayushk.jobstream.persistence.RedisJobRepository;
import io.github.pandeyayushk.jobstream.queue.RedisJobQueue;
import io.github.pandeyayushk.jobstream.queue.RedisPriorityQueueStore;
import io.github.pandeyayushk.jobstream.retry.NoOpDeadLetterQueue;
import io.github.pandeyayushk.jobstream.retry.NoRetryPolicy;
import io.github.pandeyayushk.jobstream.serialization.JacksonJobSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.RedisClient;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class MultiWorkerClaimIntegrationTest {
    private RedisClient inspector;
    private RedisClient clientA;
    private RedisClient clientB;
    private JacksonJobSerializer serializer;
    private final String queueName = "multi-worker-" + UUID.randomUUID();
    private final String recoveryCursor = RedisJobClaimStore.RECOVERY_CURSOR_KEY + ":" + UUID.randomUUID();
    private JobId jobId;
    private Worker first;
    private Worker second;
    private WorkerId firstId;
    private WorkerId secondId;

    @BeforeEach
    void setUp() {
        inspector = RedisClient.create(io.github.pandeyayushk.jobstream.testutil.RedisTestSupport.redisUri());
        clientA = RedisClient.create(io.github.pandeyayushk.jobstream.testutil.RedisTestSupport.redisUri());
        clientB = RedisClient.create(io.github.pandeyayushk.jobstream.testutil.RedisTestSupport.redisUri());
        serializer = new JacksonJobSerializer();
    }

    @AfterEach
    void tearDown() {
        if (first != null) first.stop();
        if (second != null) second.stop();
        if (jobId != null) {
            String raw = jobId.toString();
            inspector.del("jobstream:job:" + raw, RedisJobClaimStore.CLAIM_PREFIX + raw);
            inspector.zrem(RedisJobClaimStore.LEASES_KEY, raw);
            inspector.zrem("jobstream:schedule:delayed", raw);
            inspector.hdel("jobstream:schedule:targets", raw);
            for (JobStatus status : JobStatus.values()) inspector.srem("jobstream:status:" + status, raw);
        }
        if (firstId != null) deleteWorker(firstId);
        if (secondId != null) deleteWorker(secondId);
        inspector.srem("jobstream:queues", queueName);
        inspector.del(RedisPriorityQueueStore.queueKey(queueName), RedisPriorityQueueStore.membersKey(queueName),
                RedisPriorityQueueStore.sequenceKey(queueName), RedisPriorityQueueStore.legacyKey(queueName),
                recoveryCursor);
        clientA.close();
        clientB.close();
        inspector.close();
    }

    @Test
    void twoIndependentWorkersCannotOwnOrCommitOneClaimAfterRecovery() throws Exception {
        RedisJobRepository repository = new RedisJobRepository(clientA, serializer);
        RedisJobQueue queueA = new RedisJobQueue(clientA);
        Job queued = repository.save(Job.create("multi-worker", Payload.empty()).withPriority(6));
        queued = repository.save(queued.withStatus(JobStatus.QUEUED));
        jobId = queued.id();
        queueA.enqueue(jobId, queueName);

        CountDownLatch firstExecutionStarted = new CountDownLatch(1);
        CountDownLatch releaseFirstExecution = new CountDownLatch(1);
        CountDownLatch firstExecutionReturned = new CountDownLatch(1);
        CountDownLatch secondClaimAttempted = new CountDownLatch(1);
        CountDownLatch secondFailedToClaim = new CountDownLatch(1);
        CountDownLatch staleOutcomeObserved = new CountDownLatch(1);
        AtomicInteger secondExecutions = new AtomicInteger();

        RedisJobClaimStore delegateA = new RedisJobClaimStore(clientA, serializer);
        JobClaimStore observedA = new DelegatingClaimStore(delegateA) {
            @Override public boolean renew(JobClaim claim, Duration lease) {
                boolean renewed = super.renew(claim, lease);
                if (!renewed) staleOutcomeObserved.countDown();
                return renewed;
            }
            @Override public void complete(JobClaim claim, Job completed) {
                staleOutcomeObserved.countDown();
                super.complete(claim, completed);
            }
        };
        JobClaimStore observedB = new DelegatingClaimStore(new RedisJobClaimStore(clientB, serializer)) {
            @Override public Optional<JobClaim> claimNext(String queue, String worker, Duration lease) {
                secondClaimAttempted.countDown();
                Optional<JobClaim> result = super.claimNext(queue, worker, lease);
                if (result.isEmpty()) secondFailedToClaim.countDown();
                return result;
            }
        };

        firstId = WorkerId.generate();
        first = createWorker(firstId, clientA, queueA, repository, observedA, job -> {
            firstExecutionStarted.countDown();
            try { releaseFirstExecution.await(); }
            catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); }
            finally { firstExecutionReturned.countDown(); }
            return ExecutionResult.success();
        });
        RedisJobRepository repositoryB = new RedisJobRepository(clientB, serializer);
        secondId = WorkerId.generate();
        second = createWorker(secondId, clientB, new RedisJobQueue(clientB), repositoryB, observedB,
                job -> { secondExecutions.incrementAndGet(); return ExecutionResult.success(); });

        first.start();
        assertTrue(firstExecutionStarted.await(2, TimeUnit.SECONDS));
        second.start();
        assertTrue(secondClaimAttempted.await(2, TimeUnit.SECONDS));
        assertTrue(secondFailedToClaim.await(2, TimeUnit.SECONDS));

        String raw = jobId.toString();
        String claimKey = RedisJobClaimStore.CLAIM_PREFIX + raw;
        String firstToken = inspector.hget(claimKey, "token");
        assertNotNull(firstToken);
        assertEquals(firstId.toString(), inspector.hget(claimKey, "worker"));
        assertEquals(JobStatus.PROCESSING, new RedisJobRepository(inspector, serializer)
                .findById(jobId).orElseThrow().status());
        assertNotNull(inspector.zscore(RedisJobClaimStore.LEASES_KEY, raw));
        assertTrue(new RedisJobQueue(inspector).peek(queueName, 2).isEmpty());
        assertEquals(0, secondExecutions.get());

        second.stop();
        inspector.hset(claimKey, "leaseUntil", "0");
        inspector.zadd(RedisJobClaimStore.LEASES_KEY, 0, raw);
        RedisJobClaimStore recovery = new RedisJobClaimStore(inspector, serializer, recoveryCursor);
        assertEquals(1, recovery.recoverExpired(1));
        assertEquals(JobStatus.QUEUED, new RedisJobRepository(inspector, serializer)
                .findById(jobId).orElseThrow().status());
        assertFalse(inspector.exists(claimKey));
        assertNull(inspector.zscore(RedisJobClaimStore.LEASES_KEY, raw));
        assertEquals(List.of(jobId), new RedisJobQueue(inspector).peek(queueName, 1));

        releaseFirstExecution.countDown();
        assertTrue(firstExecutionReturned.await(2, TimeUnit.SECONDS));
        assertTrue(staleOutcomeObserved.await(2, TimeUnit.SECONDS));
        first.stop();
        assertEquals(JobStatus.QUEUED, new RedisJobRepository(inspector, serializer)
                .findById(jobId).orElseThrow().status());
        assertEquals(List.of(jobId), new RedisJobQueue(inspector).peek(queueName, 1));
        assertNull(inspector.hget(claimKey, "token"));
    }

    private Worker createWorker(WorkerId id, RedisClient redisClient, RedisJobQueue queue, RedisJobRepository repository,
            JobClaimStore claims, JobExecutor executor) {
        ExecutorRegistry executors = new ExecutorRegistry() {
            @Override public void register(String type, JobExecutor value) { }
            @Override public Optional<JobExecutor> get(String type) { return Optional.of(executor); }
            @Override public boolean hasExecutor(String type) { return true; }
        };
        WorkerConfig config = new WorkerConfig(queueName, 1, Duration.ofMillis(100), Duration.ofSeconds(2),
                Duration.ofSeconds(2), Duration.ofMillis(500), Duration.ofMillis(100));
        return new Worker(id, queue, repository, new RedisWorkerRegistry(redisClient, config.heartbeatTtl()),
                executors, new NoRetryPolicy(), new NoOpDeadLetterQueue(), config,
                io.github.pandeyayushk.jobstream.metrics.JobMetrics.noop(), claims);
    }

    private void deleteWorker(WorkerId id) {
        inspector.del("jobstream:worker:" + id, "jobstream:worker:" + id + ":heartbeat");
    }

    private abstract static class DelegatingClaimStore implements JobClaimStore {
        private final JobClaimStore delegate;
        private DelegatingClaimStore(JobClaimStore delegate) { this.delegate = delegate; }
        @Override public Optional<JobClaim> claimNext(String q, String w, Duration l) { return delegate.claimNext(q, w, l); }
        @Override public boolean renew(JobClaim c, Duration l) { return delegate.renew(c, l); }
        @Override public void complete(JobClaim c, Job j) { delegate.complete(c, j); }
        @Override public void retry(JobClaim c, Job j, Instant at) { delegate.retry(c, j, at); }
        @Override public void deadLetter(JobClaim c, Job j) { delegate.deadLetter(c, j); }
        @Override public int recoverExpired(int limit) { return delegate.recoverExpired(limit); }
    }
}
