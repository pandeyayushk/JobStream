package io.github.pandeyayushk.jobstream.schedule;

import io.github.pandeyayushk.jobstream.job.Job;
import io.github.pandeyayushk.jobstream.job.JobStatus;
import io.github.pandeyayushk.jobstream.queue.DelayedJobSubmissionStore;
import io.github.pandeyayushk.jobstream.redis.RedisEpochMillisScore;
import io.github.pandeyayushk.jobstream.serialization.JobSerializer;
import redis.clients.jedis.RedisClient;
import redis.clients.jedis.exceptions.JedisException;

import java.time.Instant;
import java.util.List;
import java.util.Objects;

/** Atomically persists a new PENDING Job and registers it with the existing delayed scheduler. */
public final class RedisDelayedJobSubmissionStore implements DelayedJobSubmissionStore {
    private static final String JOB_KEY_PREFIX = "jobstream:job:";
    private static final String PENDING_STATUS_KEY = "jobstream:status:PENDING";

    private static final String CREATE_AND_SCHEDULE_SCRIPT = """
            local jobType = redis.call('TYPE', KEYS[1]).ok
            if jobType ~= 'none' then return -1 end

            local statusType = redis.call('TYPE', KEYS[2]).ok
            local scheduleType = redis.call('TYPE', KEYS[3]).ok
            local targetsType = redis.call('TYPE', KEYS[4]).ok
            if (statusType ~= 'none' and statusType ~= 'set') or
               (scheduleType ~= 'none' and scheduleType ~= 'zset') or
               (targetsType ~= 'none' and targetsType ~= 'hash') then
                return -2
            end

            -- Refuse orphaned references as well as duplicate Job records; never overwrite them.
            if redis.call('SISMEMBER', KEYS[2], ARGV[2]) == 1 or
               redis.call('ZSCORE', KEYS[3], ARGV[2]) or
               redis.call('HEXISTS', KEYS[4], ARGV[2]) == 1 then
                return -3
            end

            redis.call('SET', KEYS[1], ARGV[1])
            redis.call('SADD', KEYS[2], ARGV[2])
            redis.call('ZADD', KEYS[3], ARGV[3], ARGV[2])
            redis.call('HSET', KEYS[4], ARGV[2], ARGV[4])
            return 1
            """;

    private final RedisClient client;
    private final JobSerializer serializer;
    private final String pendingStatusKey;
    private final String scheduledKey;
    private final String targetsKey;

    public RedisDelayedJobSubmissionStore(RedisClient client, JobSerializer serializer) {
        this(client, serializer, PENDING_STATUS_KEY, RedisJobScheduler.SCHEDULED_KEY,
                RedisJobScheduler.TARGETS_KEY);
    }

    RedisDelayedJobSubmissionStore(RedisClient client, JobSerializer serializer,
                                   String pendingStatusKey, String scheduledKey, String targetsKey) {
        this.client = Objects.requireNonNull(client, "RedisClient cannot be null");
        this.serializer = Objects.requireNonNull(serializer, "JobSerializer cannot be null");
        this.pendingStatusKey = Objects.requireNonNull(pendingStatusKey, "Pending status key cannot be null");
        this.scheduledKey = Objects.requireNonNull(scheduledKey, "Scheduled key cannot be null");
        this.targetsKey = Objects.requireNonNull(targetsKey, "Targets key cannot be null");
    }

    @Override
    public Job submitDelayed(Job pendingJob, Instant executeAt, String targetQueue) {
        Objects.requireNonNull(pendingJob, "Job cannot be null");
        Objects.requireNonNull(executeAt, "Execution time cannot be null");
        if (pendingJob.status() != JobStatus.PENDING) {
            throw new IllegalArgumentException("Only a new PENDING Job can be submitted with a delay");
        }
        if (targetQueue == null || targetQueue.isBlank()) {
            throw new IllegalArgumentException("Target queue cannot be null or blank");
        }
        long score = RedisEpochMillisScore.fromInstant(executeAt);
        final long nextRevision;
        try {
            nextRevision = Math.addExact(pendingJob.revision(), 1);
        } catch (ArithmeticException exhausted) {
            throw new JobSchedulingException("Job revision exhausted for " + pendingJob.id(), exhausted);
        }

        Job scheduled = pendingJob.withScheduledAt(executeAt).withRevision(nextRevision);
        String id = pendingJob.id().toString();
        try {
            Object result = client.eval(CREATE_AND_SCHEDULE_SCRIPT,
                    List.of(JOB_KEY_PREFIX + id, pendingStatusKey, scheduledKey, targetsKey),
                    List.of(serializer.serialize(scheduled), id, Long.toString(score), targetQueue));
            long code = ((Number) result).longValue();
            if (code == 1) return scheduled;
            if (code == -1) throw new JobSchedulingException("Job ID already exists: " + id);
            if (code == -3) throw new JobSchedulingException("Scheduling references already exist for Job " + id);
            throw new JobSchedulingException("Scheduler Redis keys have incompatible data types");
        } catch (JedisException failure) {
            throw new JobSchedulingException("Redis failure while atomically submitting delayed Job " + id,
                    failure);
        }
    }
}
