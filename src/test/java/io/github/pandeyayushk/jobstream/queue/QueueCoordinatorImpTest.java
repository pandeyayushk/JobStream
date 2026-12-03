package io.github.pandeyayushk.jobstream.queue;

import io.github.pandeyayushk.jobstream.job.Job;
import io.github.pandeyayushk.jobstream.job.JobStatus;
import io.github.pandeyayushk.jobstream.metrics.JobMetrics;
import io.github.pandeyayushk.jobstream.metrics.ProcessLocalJobMetrics;
import io.github.pandeyayushk.jobstream.payload.Payload;
import io.github.pandeyayushk.jobstream.redis.RedisEpochMillisScore;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

public class QueueCoordinatorImpTest {

    @Test
    public void submitTransitionsJobToQueued() {
        RecordingSubmissionStore store = new RecordingSubmissionStore();
        QueueCoordinatorImp coordinator = new QueueCoordinatorImp(store);

        Job originalJob = Job.create(
                "email",
                Payload.empty()
        );

        Job persisted = coordinator.submit(originalJob, "default");

        assertNotNull(store.originalJob);
        assertNotNull(store.queuedJob);

        assertEquals(
                JobStatus.PENDING,
                store.originalJob.status()
        );

        assertEquals(
                JobStatus.QUEUED,
                store.queuedJob.status()
        );

        assertEquals("default", store.queueName);
        assertEquals(JobStatus.QUEUED, persisted.status());
        assertEquals(1, persisted.revision());
        assertEquals(JobStatus.PENDING, originalJob.status());
        assertEquals(0, originalJob.revision());
    }

    @Test
    public void submitPassesSameJobIdToSubmissionStore() {
        RecordingSubmissionStore store = new RecordingSubmissionStore();
        QueueCoordinatorImp coordinator = new QueueCoordinatorImp(store);

        Job originalJob = Job.create(
                "email",
                Payload.empty()
        );

        coordinator.submit(originalJob, "default");

        assertEquals(
                originalJob.id(),
                store.originalJob.id()
        );

        assertEquals(
                originalJob.id(),
                store.queuedJob.id()
        );
    }

    @Test
    public void successfulSubmissionRecordsOnceAfterReturningPersistedSnapshot() {
        RecordingSubmissionStore store = new RecordingSubmissionStore();
        ProcessLocalJobMetrics metrics = new ProcessLocalJobMetrics();
        QueueCoordinatorImp coordinator = new QueueCoordinatorImp(store, metrics);

        Job persisted = coordinator.submit(Job.create("email", Payload.empty()), "default");

        assertEquals(JobStatus.QUEUED, persisted.status());
        assertEquals(1, metrics.snapshot().jobsSubmittedTotal());
    }

    @Test
    public void delayedSubmissionCalculatesDueTimestampOnceAndRecordsOnceAfterPersistence() {
        Instant now = Instant.parse("2026-12-03T12:00:00.123Z");
        AtomicInteger immediateCalls = new AtomicInteger();
        AtomicInteger delayedCalls = new AtomicInteger();
        AtomicReference<Job> receivedJob = new AtomicReference<>();
        AtomicReference<Instant> receivedAt = new AtomicReference<>();
        AtomicReference<String> receivedQueue = new AtomicReference<>();
        JobSubmissionStore immediate = (original, queued, queue) -> {
            immediateCalls.incrementAndGet();
            return queued.withRevision(1);
        };
        DelayedJobSubmissionStore delayed = (pending, executeAt, queue) -> {
            delayedCalls.incrementAndGet();
            receivedJob.set(pending);
            receivedAt.set(executeAt);
            receivedQueue.set(queue);
            return pending.withRevision(1);
        };
        ProcessLocalJobMetrics metrics = new ProcessLocalJobMetrics();
        QueueCoordinatorImp coordinator = new QueueCoordinatorImp(immediate, delayed, metrics,
                Clock.fixed(now, ZoneOffset.UTC));
        Job input = Job.create("email", Payload.empty()).withPriority(-7);

        Job persisted = coordinator.submitDelayed(input, "mail", Duration.ofMillis(2500));

        assertEquals(0, immediateCalls.get());
        assertEquals(1, delayedCalls.get());
        assertEquals(now.plusMillis(2500), receivedAt.get());
        assertEquals(receivedAt.get(), receivedJob.get().scheduledAt().orElseThrow());
        assertEquals(input.priority(), receivedJob.get().priority());
        assertEquals("mail", receivedQueue.get());
        assertEquals(1, persisted.revision());
        assertEquals(1, metrics.snapshot().jobsSubmittedTotal());
        assertTrue(input.scheduledAt().isEmpty());
    }

    @Test
    public void zeroDelayUsesExistingImmediateSubmissionPath() {
        AtomicInteger immediateCalls = new AtomicInteger();
        AtomicInteger delayedCalls = new AtomicInteger();
        QueueCoordinatorImp coordinator = new QueueCoordinatorImp((original, queued, queue) -> {
            immediateCalls.incrementAndGet();
            return queued.withRevision(1);
        }, (pending, executeAt, queue) -> {
            delayedCalls.incrementAndGet();
            return pending;
        }, JobMetrics.noop(), Clock.systemUTC());

        Job persisted = coordinator.submitDelayed(Job.create("email", Payload.empty()), "default", Duration.ZERO);

        assertEquals(JobStatus.QUEUED, persisted.status());
        assertEquals(1, immediateCalls.get());
        assertEquals(0, delayedCalls.get());
    }

    @Test
    public void invalidDelaysAndScoreRangeNeverReachDelayedStoreOrMetrics() {
        AtomicInteger calls = new AtomicInteger();
        ProcessLocalJobMetrics metrics = new ProcessLocalJobMetrics();
        DelayedJobSubmissionStore delayed = (job, executeAt, queue) -> {
            calls.incrementAndGet();
            return job;
        };
        QueueCoordinatorImp coordinator = new QueueCoordinatorImp(new RecordingSubmissionStore(), delayed, metrics,
                Clock.fixed(Instant.ofEpochMilli(RedisEpochMillisScore.MAX_EXACT_INTEGER - 1), ZoneOffset.UTC));
        Job job = Job.create("email", Payload.empty());

        assertThrows(IllegalArgumentException.class,
                () -> coordinator.submitDelayed(job, "default", Duration.ofMillis(2)));
        assertThrows(IllegalArgumentException.class,
                () -> coordinator.submitDelayed(job, "default", Duration.ofNanos(1)));
        assertThrows(IllegalArgumentException.class,
                () -> coordinator.submitDelayed(job, "default", Duration.ofMillis(-1)));
        assertThrows(IllegalArgumentException.class,
                () -> coordinator.submitDelayed(job, "default", Duration.ofSeconds(Long.MAX_VALUE)));
        assertThrows(NullPointerException.class,
                () -> coordinator.submitDelayed(job, "default", null));
        assertEquals(0, calls.get());
        assertEquals(0, metrics.snapshot().jobsSubmittedTotal());
    }

    @Test
    public void failedDelayedPersistenceDoesNotRecordSubmissionMetric() {
        ProcessLocalJobMetrics metrics = new ProcessLocalJobMetrics();
        QueueCoordinatorImp coordinator = new QueueCoordinatorImp(new RecordingSubmissionStore(),
                (job, executeAt, queue) -> { throw new QueueException("delayed persistence failed"); },
                metrics, Clock.systemUTC());

        assertThrows(QueueException.class,
                () -> coordinator.submitDelayed(Job.create("email", Payload.empty()), "default", Duration.ofMillis(1)));
        assertEquals(0, metrics.snapshot().jobsSubmittedTotal());
    }

    @Test
    public void failedSubmissionAndFaultyMetricsDoNotChangeSubmissionOutcome() {
        JobMetrics faultyMetrics = new JobMetrics() {
            @Override public void recordJobSubmitted() { throw new IllegalStateException("metrics failed"); }
            @Override public void recordJobCompleted() { }
            @Override public void recordJobFailed() { }
            @Override public void recordJobRetried() { }
            @Override public void recordJobMovedToDlq() { }
            @Override public io.github.pandeyayushk.jobstream.metrics.JobMetricsSnapshot snapshot() {
                return new io.github.pandeyayushk.jobstream.metrics.JobMetricsSnapshot(0, 0, 0, 0, 0);
            }
        };
        QueueCoordinatorImp successful = new QueueCoordinatorImp(new RecordingSubmissionStore(), faultyMetrics);
        assertDoesNotThrow(() -> successful.submit(Job.create("email", Payload.empty()), "default"));

        JobSubmissionStore failingStore = (original, queued, queue) -> {
            throw new QueueException("persistence failed");
        };
        ProcessLocalJobMetrics metrics = new ProcessLocalJobMetrics();
        QueueCoordinatorImp failing = new QueueCoordinatorImp(failingStore, metrics);
        assertThrows(QueueException.class,
                () -> failing.submit(Job.create("email", Payload.empty()), "default"));
        assertEquals(0, metrics.snapshot().jobsSubmittedTotal());
    }

    @Test
    public void submitRejectsNullJob() {
        RecordingSubmissionStore store = new RecordingSubmissionStore();
        QueueCoordinatorImp coordinator = new QueueCoordinatorImp(store);

        assertThrows(
                NullPointerException.class,
                () -> coordinator.submit(null, "default")
        );
    }

    @Test
    public void submitRejectsNullQueueName() {
        RecordingSubmissionStore store = new RecordingSubmissionStore();
        QueueCoordinatorImp coordinator = new QueueCoordinatorImp(store);

        Job job = Job.create(
                "email",
                Payload.empty()
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> coordinator.submit(job, null)
        );
    }

    @Test
    public void submitRejectsBlankQueueName() {
        RecordingSubmissionStore store = new RecordingSubmissionStore();
        QueueCoordinatorImp coordinator = new QueueCoordinatorImp(store);

        Job job = Job.create(
                "email",
                Payload.empty()
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> coordinator.submit(job, "   ")
        );
    }

    @Test
    public void submitPropagatesInvalidJobTransition() {
        RecordingSubmissionStore store = new RecordingSubmissionStore();
        QueueCoordinatorImp coordinator = new QueueCoordinatorImp(store);

        Job pendingJob = Job.create(
                "email",
                Payload.empty()
        );

        Job queuedJob = pendingJob.withStatus(JobStatus.QUEUED);
        Job processingJob = queuedJob.withStatus(JobStatus.PROCESSING);

        assertThrows(
                IllegalStateException.class,
                () -> coordinator.submit(processingJob, "default")
        );

        assertNull(store.originalJob);
        assertNull(store.queuedJob);
    }

    private static class RecordingSubmissionStore
            implements JobSubmissionStore {

        private Job originalJob;
        private Job queuedJob;
        private String queueName;

        @Override
        public Job submit(
                Job originalJob,
                Job queuedJob,
                String queueName
        ) {
            this.originalJob = originalJob;
            this.queuedJob = queuedJob;
            this.queueName = queueName;
            return queuedJob.withRevision(originalJob.revision() + 1);
        }
    }
}
