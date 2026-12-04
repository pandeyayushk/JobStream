package io.github.pandeyayushk.jobstream.schedule;

import io.github.pandeyayushk.jobstream.job.Job;
import io.github.pandeyayushk.jobstream.job.JobId;
import io.github.pandeyayushk.jobstream.job.JobStatus;
import io.github.pandeyayushk.jobstream.metrics.ProcessLocalJobMetrics;
import io.github.pandeyayushk.jobstream.payload.Payload;
import io.github.pandeyayushk.jobstream.persistence.RedisJobRepository;
import io.github.pandeyayushk.jobstream.queue.QueueCoordinatorImp;
import io.github.pandeyayushk.jobstream.queue.RedisJobQueue;
import io.github.pandeyayushk.jobstream.queue.RedisPriorityQueueStore;
import io.github.pandeyayushk.jobstream.redis.RedisEpochMillisScore;
import io.github.pandeyayushk.jobstream.serialization.JacksonJobSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.RedisClient;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.*;

class RedisDelayedJobSubmissionIntegrationTest {
    private static final Instant NOW = Instant.parse("2026-12-03T12:00:00.000Z");
    private RedisClient client;
    private JacksonJobSerializer serializer;
    private RedisJobRepository repository;
    private RedisJobQueue readyQueue;
    private String suffix;
    private String queueName;
    private String scheduledKey;
    private String targetsKey;
    private String cursorKey;
    private String registryKey;
    private final List<JobId> ids = new ArrayList<>();

    @BeforeEach
    void setUp() {
        client = RedisClient.create(io.github.pandeyayushk.jobstream.testutil.RedisTestSupport.redisUri());
        serializer = new JacksonJobSerializer();
        repository = new RedisJobRepository(client, serializer);
        readyQueue = new RedisJobQueue(client);
        suffix = UUID.randomUUID().toString();
        queueName = "delayed-submit-" + suffix;
        scheduledKey = "jobstream:test:schedule:" + suffix;
        targetsKey = "jobstream:test:targets:" + suffix;
        cursorKey = "jobstream:test:cursor:" + suffix;
        registryKey = "jobstream:test:queues:" + suffix;
    }

    @AfterEach
    void tearDown() {
        for (JobId id : ids) {
            String raw = id.toString();
            String member = client.hget(RedisPriorityQueueStore.membersKey(queueName), raw);
            if (member != null) {
                client.zrem(RedisPriorityQueueStore.queueKey(queueName), member);
                client.hdel(RedisPriorityQueueStore.membersKey(queueName), raw);
            }
            client.del("jobstream:job:" + raw);
            for (JobStatus status : JobStatus.values()) client.srem("jobstream:status:" + status, raw);
            client.zrem(scheduledKey, raw);
            client.hdel(targetsKey, raw);
        }
        client.srem(registryKey, queueName);
        client.srem("jobstream:queues", queueName);
        client.del(scheduledKey, targetsKey, cursorKey, registryKey,
                RedisPriorityQueueStore.queueKey(queueName),
                RedisPriorityQueueStore.membersKey(queueName),
                RedisPriorityQueueStore.sequenceKey(queueName),
                RedisPriorityQueueStore.legacyKey(queueName));
        client.close();
    }

    @Test
    void delayedCreatePersistsPendingJobAndExistingPollerReleasesInPriorityOrder() {
        ProcessLocalJobMetrics metrics = new ProcessLocalJobMetrics();
        RedisDelayedJobSubmissionStore delayedStore = store("jobstream:status:PENDING", scheduledKey, targetsKey);
        QueueCoordinatorImp coordinator = new QueueCoordinatorImp(
                (original, queued, queue) -> fail("Delayed submission must not use immediate store"),
                delayedStore, metrics, Clock.fixed(NOW, ZoneOffset.UTC));

        Job low = submit(coordinator, -2, 2000);
        Job highFirst = submit(coordinator, 10, 1000);
        Job highSecond = submit(coordinator, 10, 1500);

        for (Job job : List.of(low, highFirst, highSecond)) {
            String id = job.id().toString();
            assertEquals(JobStatus.PENDING, repository.findById(job.id()).orElseThrow().status());
            assertTrue(client.sismember("jobstream:status:PENDING", id));
            assertEquals(job.scheduledAt().orElseThrow().toEpochMilli(),
                    client.zscore(scheduledKey, id).longValue());
            assertEquals(queueName, client.hget(targetsKey, id));
            assertEquals(0, readyQueue.size(queueName));
        }
        assertEquals(3, metrics.snapshot().jobsSubmittedTotal());

        RedisSchedulerPoller poller = new RedisSchedulerPoller(client, serializer,
                Clock.fixed(NOW.plusMillis(2500), ZoneOffset.UTC), scheduledKey, targetsKey,
                cursorKey, () -> { }, registryKey);
        SchedulerPollResult result = poller.pollOnce(10);

        assertEquals(3, result.released());
        assertEquals(List.of(highFirst.id(), highSecond.id(), low.id()), readyQueue.peek(queueName, 3));
        assertEquals(JobStatus.QUEUED, repository.findById(low.id()).orElseThrow().status());
        for (Job job : List.of(low, highFirst, highSecond)) {
            Job released = repository.findById(job.id()).orElseThrow();
            assertEquals(job.priority(), released.priority());
            assertEquals(2, released.revision());
            assertNull(client.zscore(scheduledKey, job.id().toString()));
            assertNull(client.hget(targetsKey, job.id().toString()));
        }
    }

    @Test
    void duplicateIdAndEachWrongTypeValidationBoundaryLeaveAllSubmissionDataUntouched() {
        Job existing = Job.create("existing", Payload.empty());
        ids.add(existing.id());
        Job persistedExisting = repository.save(existing);
        String before = client.get("jobstream:job:" + existing.id());
        RedisDelayedJobSubmissionStore defaultStore = store("jobstream:status:PENDING", scheduledKey, targetsKey);
        assertThrows(JobSchedulingException.class,
                () -> defaultStore.submitDelayed(existing, NOW, queueName));
        assertEquals(before, client.get("jobstream:job:" + existing.id()));
        assertNull(client.zscore(scheduledKey, existing.id().toString()));
        assertNull(client.hget(targetsKey, existing.id().toString()));
        assertEquals(1, client.sismember("jobstream:status:PENDING", existing.id().toString()) ? 1 : 0);
        assertEquals(0, readyQueue.size(queueName));

        for (String boundary : List.of("status", "schedule", "targets")) {
            String localStatus = "jobstream:test:pending:" + suffix + ":" + boundary;
            String localSchedule = "jobstream:test:wrong-schedule:" + suffix + ":" + boundary;
            String localTargets = "jobstream:test:wrong-targets:" + suffix + ":" + boundary;
            String wrongKey = switch (boundary) {
                case "status" -> localStatus;
                case "schedule" -> localSchedule;
                default -> localTargets;
            };
            client.set(wrongKey, "preserve-me");
            Job candidate = Job.create("atomic-test", Payload.empty()).withPriority(7);
            ids.add(candidate.id());
            RedisDelayedJobSubmissionStore store = store(localStatus, localSchedule, localTargets);
            assertThrows(JobSchedulingException.class,
                    () -> store.submitDelayed(candidate, NOW, queueName), boundary);
            String id = candidate.id().toString();
            assertNull(client.get("jobstream:job:" + id), boundary);
            if (!boundary.equals("status")) assertFalse(client.exists(localStatus), boundary);
            if (!boundary.equals("schedule")) assertNull(client.zscore(localSchedule, id), boundary);
            if (!boundary.equals("targets")) assertNull(client.hget(localTargets, id), boundary);
            assertEquals("preserve-me", client.get(wrongKey), boundary);
            assertEquals(0, readyQueue.size(queueName), boundary);
        }
        assertEquals(persistedExisting.revision(), repository.findById(existing.id()).orElseThrow().revision());
    }

    @Test
    void concurrentDelayedCreationsKeepAllRecordsAndIndexesConsistent() throws Exception {
        RedisDelayedJobSubmissionStore store = store("jobstream:status:PENDING", scheduledKey, targetsKey);
        var executor = Executors.newFixedThreadPool(8);
        try {
            List<Future<Job>> futures = new ArrayList<>();
            for (int index = 0; index < 32; index++) {
                Job job = Job.create("parallel", Payload.empty()).withPriority(index - 16);
                ids.add(job.id());
                futures.add(executor.submit(() -> store.submitDelayed(job, NOW.plusMillis(1000), queueName)));
            }
            for (Future<Job> future : futures) {
                Job persisted = future.get();
                assertEquals(1, persisted.revision());
                assertTrue(client.sismember("jobstream:status:PENDING", persisted.id().toString()));
                assertEquals(queueName, client.hget(targetsKey, persisted.id().toString()));
                assertEquals((double) RedisEpochMillisScore.fromInstant(NOW.plusMillis(1000)),
                        client.zscore(scheduledKey, persisted.id().toString()));
            }
            assertEquals(32, client.zcard(scheduledKey));
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void concurrentCreationOfSameJobIdCommitsExactlyOneConsistentSchedule() throws Exception {
        RedisDelayedJobSubmissionStore store = store("jobstream:status:PENDING", scheduledKey, targetsKey);
        Job candidate = Job.create("same-id", Payload.empty()).withPriority(Integer.MIN_VALUE);
        ids.add(candidate.id());
        var executor = Executors.newFixedThreadPool(2);
        try {
            var first = executor.submit(() -> attemptDelayedCreate(store, candidate, NOW.plusMillis(1000)));
            var second = executor.submit(() -> attemptDelayedCreate(store, candidate, NOW.plusMillis(2000)));
            List<Object> results = List.of(first.get(), second.get());
            assertEquals(1, results.stream().filter(Job.class::isInstance).count());
            assertEquals(1, results.stream().filter(Throwable.class::isInstance).count());

            Job authoritative = repository.findById(candidate.id()).orElseThrow();
            assertEquals(JobStatus.PENDING, authoritative.status());
            assertEquals(Integer.MIN_VALUE, authoritative.priority());
            assertEquals(1, authoritative.revision());
            assertEquals(1, client.zscore(scheduledKey, candidate.id().toString()) == null ? 0 : 1);
            assertEquals(authoritative.scheduledAt().orElseThrow().toEpochMilli(),
                    client.zscore(scheduledKey, candidate.id().toString()).longValue());
            assertEquals(queueName, client.hget(targetsKey, candidate.id().toString()));
            assertTrue(client.sismember("jobstream:status:PENDING", candidate.id().toString()));
            assertEquals(0, readyQueue.size(queueName));
        } finally {
            executor.shutdownNow();
        }
    }

    private Object attemptDelayedCreate(RedisDelayedJobSubmissionStore store, Job job, Instant executeAt) {
        try {
            return store.submitDelayed(job.withScheduledAt(executeAt), executeAt, queueName);
        } catch (RuntimeException exception) {
            return exception;
        }
    }

    private RedisDelayedJobSubmissionStore store(String pendingStatusKey, String schedule, String targets) {
        return new RedisDelayedJobSubmissionStore(client, serializer, pendingStatusKey, schedule, targets);
    }

    private Job submit(QueueCoordinatorImp coordinator, int priority, long delayMillis) {
        Job input = Job.create("delayed", Payload.of(java.util.Map.of("secret", "not-output")))
                .withPriority(priority);
        Job persisted = coordinator.submitDelayed(input, queueName, java.time.Duration.ofMillis(delayMillis));
        ids.add(persisted.id());
        return persisted;
    }
}
