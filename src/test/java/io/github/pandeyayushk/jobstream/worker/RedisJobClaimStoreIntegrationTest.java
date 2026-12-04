package io.github.pandeyayushk.jobstream.worker;

import io.github.pandeyayushk.jobstream.job.Job;
import io.github.pandeyayushk.jobstream.job.JobId;
import io.github.pandeyayushk.jobstream.job.JobStatus;
import io.github.pandeyayushk.jobstream.payload.Payload;
import io.github.pandeyayushk.jobstream.persistence.RedisJobRepository;
import io.github.pandeyayushk.jobstream.queue.RedisJobQueue;
import io.github.pandeyayushk.jobstream.queue.RedisPriorityQueueStore;
import io.github.pandeyayushk.jobstream.serialization.JacksonJobSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.RedisClient;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class RedisJobClaimStoreIntegrationTest {
    private RedisClient client;
    private JacksonJobSerializer serializer;
    private RedisJobRepository repository;
    private RedisJobQueue queue;
    private RedisJobClaimStore claims;
    private final String queueName = "claim-test-" + UUID.randomUUID();
    private final String recoveryCursor = RedisJobClaimStore.RECOVERY_CURSOR_KEY + ":" + UUID.randomUUID();
    private final java.util.List<JobId> ids = new java.util.ArrayList<>();

    @BeforeEach
    void setUp() {
        client = RedisClient.create(io.github.pandeyayushk.jobstream.testutil.RedisTestSupport.redisUri());
        serializer = new JacksonJobSerializer();
        repository = new RedisJobRepository(client, serializer);
        queue = new RedisJobQueue(client);
        claims = new RedisJobClaimStore(client, serializer, recoveryCursor);
    }

    @AfterEach
    void tearDown() {
        for (JobId id : ids) {
            String raw = id.toString();
            client.del("jobstream:job:" + raw, RedisJobClaimStore.CLAIM_PREFIX + raw);
            client.zrem(RedisJobClaimStore.LEASES_KEY, raw);
            client.zrem(io.github.pandeyayushk.jobstream.schedule.RedisJobScheduler.SCHEDULED_KEY, raw);
            client.hdel(io.github.pandeyayushk.jobstream.schedule.RedisJobScheduler.TARGETS_KEY, raw);
            client.lrem("jobstream:queue:dead-letter", 0, raw);
            for (JobStatus state : JobStatus.values()) client.srem("jobstream:status:" + state, raw);
        }
        client.srem("jobstream:queues", queueName);
        client.del(recoveryCursor);
        client.del(RedisPriorityQueueStore.queueKey(queueName), RedisPriorityQueueStore.membersKey(queueName),
                RedisPriorityQueueStore.sequenceKey(queueName), RedisPriorityQueueStore.legacyKey(queueName));
        client.close();
    }

    @Test
    void claimAtomicallyRemovesQueueEntryAndRecordsQueueAndUniqueToken() {
        Job queued = queuedJob();
        JobClaim claim = claims.claimNext(queueName, UUID.randomUUID().toString(), Duration.ofSeconds(10)).orElseThrow();
        assertEquals(queued.id(), claim.job().id());
        assertEquals(queueName, claim.sourceQueue());
        assertEquals(JobStatus.PROCESSING, repository.findById(queued.id()).orElseThrow().status());
        assertTrue(queue.peek(queueName, 5).isEmpty());
        JobClaim alteredSnapshot = new JobClaim(claim.job().withPriority(99), claim.sourceQueue(),
                claim.workerId(), claim.token(), claim.attempt(), claim.leaseExpiresAt());
        assertThrows(WorkerException.class, () -> claims.complete(alteredSnapshot,
                alteredSnapshot.job().withStatus(JobStatus.COMPLETED)
                        .withRevision(alteredSnapshot.job().revision() + 1)));

        assertTrue(claims.renew(claim, Duration.ofSeconds(10)));
        Job done = claim.job().withStatus(JobStatus.COMPLETED).withRevision(claim.job().revision() + 1);
        claims.complete(claim, done);
        assertEquals(JobStatus.COMPLETED, repository.findById(queued.id()).orElseThrow().status());
        assertFalse(claims.renew(claim, Duration.ofSeconds(10)));
        assertEquals(0, claims.recoverExpired(1));
    }

    @Test
    void onlyOneConcurrentWorkerCanClaimSameQueueEntry() throws Exception {
        Job queued = queuedJob();
        try (var workers = Executors.newFixedThreadPool(2)) {
            var first = workers.submit(() -> claims.claimNext(queueName, "worker-a", Duration.ofSeconds(10)));
            var second = workers.submit(() -> claims.claimNext(queueName, "worker-b", Duration.ofSeconds(10)));
            int won = (first.get().isPresent() ? 1 : 0) + (second.get().isPresent() ? 1 : 0);
            assertEquals(1, won);
        }
        assertEquals(JobStatus.PROCESSING, repository.findById(queued.id()).orElseThrow().status());
    }

    @Test
    void expiredClaimIsFencedAndRecoveredToItsRecordedPriorityQueue() {
        Job queued = queuedJob(17);
        JobClaim claim = claims.claimNext(queueName, "worker", Duration.ofSeconds(10)).orElseThrow();
        String raw = queued.id().toString();
        client.hset(RedisJobClaimStore.CLAIM_PREFIX + raw, "leaseUntil", "0");
        client.zadd(RedisJobClaimStore.LEASES_KEY, 0, raw);

        assertEquals(1, claims.recoverExpired(1));
        assertRecoveredState(queued.withPriority(17), claim);
        JobClaim reclaimed = claims.claimNext(queueName, "next-worker", Duration.ofSeconds(10)).orElseThrow();
        assertNotEquals(claim.token(), reclaimed.token());
        assertFalse(claims.renew(claim, Duration.ofSeconds(10)));
    }

    @Test
    void retryDispositionAtomicallyPersistsRetryAndDestinationIndexes() {
        Job queued = queuedJob(9);
        JobClaim claim = claims.claimNext(queueName, "worker", Duration.ofSeconds(10)).orElseThrow();
        var due = java.time.Instant.now().plusSeconds(30);
        Job retrying = claim.job().withStatus(JobStatus.FAILED).withMetadata("failure.reason", "transient")
                .withRetryAttempt("transient").withScheduledAt(due)
                .withRevision(claim.job().revision() + 1);

        claims.retry(claim, retrying, due);

        Job persisted = repository.findById(queued.id()).orElseThrow();
        assertEquals(JobStatus.RETRYING, persisted.status());
        assertEquals(1, persisted.retryCount());
        assertEquals(9, persisted.priority());
        assertEquals(due.toEpochMilli(), Double.valueOf(client.zscore(
                io.github.pandeyayushk.jobstream.schedule.RedisJobScheduler.SCHEDULED_KEY,
                queued.id().toString())).longValue());
        assertEquals(queueName, client.hget(io.github.pandeyayushk.jobstream.schedule.RedisJobScheduler.TARGETS_KEY,
                queued.id().toString()));
        assertFalse(client.exists(RedisJobClaimStore.CLAIM_PREFIX + queued.id()));
    }

    @Test
    void terminalDispositionAtomicallyPersistsDeadStatusAndDlqMembership() {
        Job queued = queuedJob();
        JobClaim claim = claims.claimNext(queueName, "worker", Duration.ofSeconds(10)).orElseThrow();
        Job dead = claim.job().withStatus(JobStatus.FAILED).withMetadata("failure.reason", "terminal")
                .withStatus(JobStatus.DEAD).withRevision(claim.job().revision() + 1);

        claims.deadLetter(claim, dead);

        assertEquals(JobStatus.DEAD, repository.findById(queued.id()).orElseThrow().status());
        assertTrue(client.lrange("jobstream:queue:dead-letter", 0, -1)
                .contains(queued.id().toString()));
        assertFalse(client.exists(RedisJobClaimStore.CLAIM_PREFIX + queued.id()));
    }

    @Test
    void expiredLeaseCannotBeRenewedAndTwoSchedulersRecoverOnlyOnce() throws Exception {
        Job queued = queuedJob();
        JobClaim claim = claims.claimNext(queueName, "worker", Duration.ofSeconds(10)).orElseThrow();
        String raw = queued.id().toString();
        client.hset(RedisJobClaimStore.CLAIM_PREFIX + raw, "leaseUntil", "0");
        client.zadd(RedisJobClaimStore.LEASES_KEY, 0, raw);
        assertFalse(claims.renew(claim, Duration.ofSeconds(10)));

        try (var schedulers = Executors.newFixedThreadPool(2)) {
            var first = schedulers.submit(() -> claims.recoverExpired(1));
            var second = schedulers.submit(() -> claims.recoverExpired(1));
            assertEquals(1, first.get() + second.get());
        }
        assertEquals(JobStatus.QUEUED, repository.findById(queued.id()).orElseThrow().status());
        assertTrue(claims.recoverExpired(1) <= 1);
    }

    @Test
    void concurrentRenewalVersusExpiredRecoveryAllowsOnlyRecoveryToWin() throws Exception {
        Job queued = queuedJob(3);
        JobClaim claim = claims.claimNext(queueName, "worker", Duration.ofSeconds(10)).orElseThrow();
        String raw = queued.id().toString();
        client.hset(RedisJobClaimStore.CLAIM_PREFIX + raw, "leaseUntil", "0");
        client.zadd(RedisJobClaimStore.LEASES_KEY, 0, raw);

        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        try (var race = Executors.newFixedThreadPool(2)) {
            var renewal = race.submit(() -> {
                ready.countDown(); start.await();
                return claims.renew(claim, Duration.ofSeconds(10));
            });
            var recovery = race.submit(() -> {
                ready.countDown(); start.await();
                return claims.recoverExpired(1);
            });
            assertTrue(ready.await(2, TimeUnit.SECONDS));
            start.countDown();
            assertFalse(renewal.get());
            assertEquals(1, recovery.get());
        }

        assertRecoveredState(queued, claim);
    }

    @Test
    void concurrentCompletionVersusExpiredRecoveryAllowsOnlyRecoveryToWin() throws Exception {
        Job queued = queuedJob(-4);
        JobClaim claim = claims.claimNext(queueName, "worker", Duration.ofSeconds(10)).orElseThrow();
        String raw = queued.id().toString();
        client.hset(RedisJobClaimStore.CLAIM_PREFIX + raw, "leaseUntil", "0");
        client.zadd(RedisJobClaimStore.LEASES_KEY, 0, raw);
        Job completed = claim.job().withStatus(JobStatus.COMPLETED)
                .withRevision(claim.job().revision() + 1);

        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        try (var race = Executors.newFixedThreadPool(2)) {
            var completion = race.submit(() -> {
                ready.countDown(); start.await();
                try { claims.complete(claim, completed); return true; }
                catch (WorkerException stale) { return false; }
            });
            var recovery = race.submit(() -> {
                ready.countDown(); start.await();
                return claims.recoverExpired(1);
            });
            assertTrue(ready.await(2, TimeUnit.SECONDS));
            start.countDown();
            assertFalse(completion.get());
            assertEquals(1, recovery.get());
        }

        assertRecoveredState(queued, claim);
    }

    @Test
    void successfulRenewalKeepsAnUnexpiredClaimOutOfRecovery() {
        Job queued = queuedJob();
        JobClaim claim = claims.claimNext(queueName, "worker", Duration.ofSeconds(10)).orElseThrow();

        assertTrue(claims.renew(claim, Duration.ofSeconds(10)));
        assertEquals(0, claims.recoverExpired(1));
        assertEquals(JobStatus.PROCESSING, repository.findById(queued.id()).orElseThrow().status());
        assertTrue(client.exists(RedisJobClaimStore.CLAIM_PREFIX + queued.id()));
        assertTrue(client.zscore(RedisJobClaimStore.LEASES_KEY, queued.id().toString())
                > System.currentTimeMillis());
        assertTrue(queue.peek(queueName, 1).isEmpty());
    }

    private void assertRecoveredState(Job queued, JobClaim claim) {
        String raw = queued.id().toString();
        Job persisted = repository.findById(queued.id()).orElseThrow();
        assertEquals(JobStatus.QUEUED, persisted.status());
        assertEquals(claim.job().revision() + 1, persisted.revision());
        assertEquals(queued.priority(), persisted.priority());
        assertFalse(client.exists(RedisJobClaimStore.CLAIM_PREFIX + raw));
        assertNull(client.zscore(RedisJobClaimStore.LEASES_KEY, raw));
        assertEquals(List.of(queued.id()), queue.peek(queueName, 1));
        String member = client.hget(RedisPriorityQueueStore.membersKey(queueName), raw);
        assertNotNull(member);
        assertTrue(member.endsWith(":" + raw));
        assertFalse(claims.renew(claim, Duration.ofSeconds(10)));
        assertThrows(WorkerException.class, () -> claims.complete(claim,
                claim.job().withStatus(JobStatus.COMPLETED).withRevision(claim.job().revision() + 1)));
        var due = java.time.Instant.now().plusSeconds(10);
        Job retry = claim.job().withStatus(JobStatus.FAILED).withRetryAttempt("stale")
                .withScheduledAt(due).withRevision(claim.job().revision() + 1);
        assertThrows(WorkerException.class, () -> claims.retry(claim, retry, due));
        Job dead = claim.job().withStatus(JobStatus.FAILED).withStatus(JobStatus.DEAD)
                .withRevision(claim.job().revision() + 1);
        assertThrows(WorkerException.class, () -> claims.deadLetter(claim, dead));
        assertEquals(JobStatus.QUEUED, repository.findById(queued.id()).orElseThrow().status());
        assertNull(client.zscore(io.github.pandeyayushk.jobstream.schedule.RedisJobScheduler.SCHEDULED_KEY, raw));
        assertNull(client.hget(io.github.pandeyayushk.jobstream.schedule.RedisJobScheduler.TARGETS_KEY, raw));
        assertFalse(client.lrange("jobstream:queue:dead-letter", 0, -1).contains(raw));
    }

    @Test
    void recoveryBatchNeverProcessesMoreThanItsLimit() {
        for (int i = 0; i < 3; i++) {
            Job queued = queuedJob();
            claims.claimNext(queueName, "worker-" + i, Duration.ofSeconds(10)).orElseThrow();
            String raw = queued.id().toString();
            client.hset(RedisJobClaimStore.CLAIM_PREFIX + raw, "leaseUntil", "0");
            client.zadd(RedisJobClaimStore.LEASES_KEY, 0, raw);
        }
        assertEquals(1, claims.recoverExpired(1));
        assertEquals(1, claims.recoverExpired(1));
        assertEquals(1, claims.recoverExpired(1));
        assertEquals(0, claims.recoverExpired(1));
    }

    @Test
    void incompatibleClaimRecordTypeFailsBeforeRemovingTheQueueEntry() {
        Job queued = queuedJob();
        client.set(RedisJobClaimStore.CLAIM_PREFIX + queued.id(), "wrong-type");

        assertThrows(WorkerException.class,
                () -> claims.claimNext(queueName, "worker", Duration.ofSeconds(10)));
        assertEquals(JobStatus.QUEUED, repository.findById(queued.id()).orElseThrow().status());
        assertEquals(List.of(queued.id()), queue.peek(queueName, 1));
    }

    @Test
    void missingJobOrMembershipReferenceIsCleanedWithoutClaimingAnything() {
        Job missingRecord = queuedJob();
        client.del("jobstream:job:" + missingRecord.id());
        assertTrue(claims.claimNext(queueName, "worker", Duration.ofSeconds(10)).isEmpty());
        assertFalse(queue.peek(queueName, 5).contains(missingRecord.id()));

        Job missingMembership = queuedJob();
        client.hdel(RedisPriorityQueueStore.membersKey(queueName), missingMembership.id().toString());
        assertTrue(claims.claimNext(queueName, "worker", Duration.ofSeconds(10)).isEmpty());
        assertFalse(queue.peek(queueName, 5).contains(missingMembership.id()));
    }

    @Test
    void invalidRecoveryDestinationIsRetainedForOperatorRepair() {
        Job queued = queuedJob();
        claims.claimNext(queueName, "worker", Duration.ofSeconds(10)).orElseThrow();
        String raw = queued.id().toString();
        client.hset(RedisJobClaimStore.CLAIM_PREFIX + raw, "queue", "");
        client.hset(RedisJobClaimStore.CLAIM_PREFIX + raw, "leaseUntil", "0");
        client.zadd(RedisJobClaimStore.LEASES_KEY, 0, raw);

        assertEquals(0, claims.recoverExpired(1));
        assertTrue(client.exists(RedisJobClaimStore.CLAIM_PREFIX + raw));
        assertEquals(JobStatus.PROCESSING, repository.findById(queued.id()).orElseThrow().status());
    }

    @Test
    void legacyListIsMigratedBeforeAtomicClaimAndExistingProcessingJobIsNotRecovered() {
        Job oldQueued = repository.save(Job.create("legacy-claim", Payload.empty()));
        oldQueued = repository.save(oldQueued.withStatus(JobStatus.QUEUED));
        ids.add(oldQueued.id());
        client.lpush(RedisPriorityQueueStore.legacyKey(queueName), oldQueued.id().toString());
        JobClaim claim = claims.claimNext(queueName, "worker", Duration.ofSeconds(10)).orElseThrow();
        assertEquals(oldQueued.id(), claim.job().id());
        assertFalse(client.exists(RedisPriorityQueueStore.legacyKey(queueName)));

        Job orphanedProcessing = repository.save(Job.create("old-processing", Payload.empty()));
        orphanedProcessing = repository.save(orphanedProcessing.withStatus(JobStatus.QUEUED));
        orphanedProcessing = repository.save(orphanedProcessing.withStatus(JobStatus.PROCESSING));
        ids.add(orphanedProcessing.id());
        queue.enqueue(orphanedProcessing.id(), queueName);
        assertTrue(claims.claimNext(queueName, "worker", Duration.ofSeconds(10)).isEmpty());
        assertEquals(JobStatus.PROCESSING, repository.findById(orphanedProcessing.id()).orElseThrow().status());
        assertFalse(queue.peek(queueName, 10).contains(orphanedProcessing.id()));
    }

    private Job queuedJob() {
        return queuedJob(0);
    }

    private Job queuedJob(int priority) {
        Job job = Job.create("claim-test", Payload.empty());
        job = job.withPriority(priority);
        ids.add(job.id());
        job = repository.save(job);
        job = repository.save(job.withStatus(JobStatus.QUEUED));
        queue.enqueue(job.id(), queueName);
        return job;
    }
}
