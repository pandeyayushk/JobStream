package io.github.pandeyayushk.jobstream.worker;

import io.github.pandeyayushk.jobstream.job.Job;
import io.github.pandeyayushk.jobstream.job.JobId;
import io.github.pandeyayushk.jobstream.job.JobStatus;
import io.github.pandeyayushk.jobstream.queue.RedisPriorityQueueStore;
import io.github.pandeyayushk.jobstream.schedule.RedisJobScheduler;
import io.github.pandeyayushk.jobstream.serialization.JobSerializer;
import io.github.pandeyayushk.jobstream.serialization.SerializationException;
import redis.clients.jedis.RedisClient;
import redis.clients.jedis.exceptions.JedisException;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Redis-native claim protocol. Claim records contain references and ownership metadata only;
 * the serialized Job remains authoritative.
 */
public final class RedisJobClaimStore implements JobClaimStore {
    public static final String LEASES_KEY = "jobstream:claims:leases";
    public static final String CLAIM_PREFIX = "jobstream:claim:";
    public static final String RECOVERY_CURSOR_KEY = "jobstream:claims:recovery-cursor";
    private static final String JOB_PREFIX = "jobstream:job:";
    private static final String STATUS_PREFIX = "jobstream:status:";
    private static final String DLQ_KEY = "jobstream:queue:dead-letter";
    private static final long MAX_EXACT_SCORE = 1L << 53;

    private static final String CLAIM_SCRIPT = """
            local function typ(k) return redis.call('TYPE', k).ok end
            local expected = {'zset','hash','string','set','set','hash','zset'}
            for i=1,7 do local t=typ(KEYS[i]); if t~='none' and t~=expected[i] then return {-1} end end
            local member=redis.call('HGET',KEYS[2],ARGV[1])
            if not member then
              if redis.call('ZSCORE',KEYS[1],ARGV[2]) then redis.call('ZREM',KEYS[1],ARGV[2]) end
              return {2}
            end
            if member~=ARGV[2] or not redis.call('ZSCORE',KEYS[1],member) then return {0} end
            local current=redis.call('GET',KEYS[3])
            if not current then redis.call('ZREM',KEYS[1],member); redis.call('HDEL',KEYS[2],ARGV[1]); return {2} end
            if current~=ARGV[3] then return {0} end
            if redis.call('HEXISTS',KEYS[6],ARGV[1])==1 then return {0} end
            local ok,data=pcall(cjson.decode,current)
            if not ok or type(data)~='table' then return {0} end
            if data.status~='QUEUED' then
              redis.call('ZREM',KEYS[1],member); redis.call('HDEL',KEYS[2],ARGV[1]); return {2}
            end
            local time=redis.call('TIME')
            local now=tonumber(time[1])*1000+math.floor(tonumber(time[2])/1000)
            local expiry=now+tonumber(ARGV[7])
            if expiry>9007199254740991 then return {-1} end
            redis.call('SET',KEYS[3],ARGV[4])
            redis.call('SREM',KEYS[4],ARGV[1]); redis.call('SADD',KEYS[5],ARGV[1])
            redis.call('ZREM',KEYS[1],member); redis.call('HDEL',KEYS[2],ARGV[1])
            redis.call('HSET',KEYS[6],'token',ARGV[5],'queue',ARGV[6],'worker',ARGV[8],
              'attempt',ARGV[9],'revision',ARGV[10],'leaseUntil',tostring(expiry))
            redis.call('ZADD',KEYS[7],expiry,ARGV[1])
            return {1,expiry}
            """;

    private static final String RENEW_SCRIPT = """
            local ct=redis.call('TYPE',KEYS[1]).ok; local zt=redis.call('TYPE',KEYS[2]).ok
            if (ct~='none' and ct~='hash') or (zt~='none' and zt~='zset') then return -1 end
            if redis.call('HGET',KEYS[1],'token')~=ARGV[1] then return 0 end
            if redis.call('HGET',KEYS[1],'revision')~=ARGV[4] then return 0 end
            local time=redis.call('TIME'); local now=tonumber(time[1])*1000+math.floor(tonumber(time[2])/1000)
            local expiry=tonumber(redis.call('HGET',KEYS[1],'leaseUntil') or '0')
            if expiry<=now then return 0 end
            expiry=now+tonumber(ARGV[2]); if expiry>9007199254740991 then return -1 end
            redis.call('HSET',KEYS[1],'leaseUntil',tostring(expiry)); redis.call('ZADD',KEYS[2],expiry,ARGV[3])
            return 1
            """;

    private static final String COMPLETE_SCRIPT = """
            local types={ 'hash','zset','string','set','set' }
            for i=1,5 do local t=redis.call('TYPE',KEYS[i]).ok; if t~='none' and t~=types[i] then return -1 end end
            if redis.call('HGET',KEYS[1],'token')~=ARGV[1] then return 0 end
            if redis.call('HGET',KEYS[1],'revision')~=ARGV[6] then return 0 end
            local time=redis.call('TIME'); local now=tonumber(time[1])*1000+math.floor(tonumber(time[2])/1000)
            if tonumber(redis.call('HGET',KEYS[1],'leaseUntil') or '0')<=now then return 0 end
            if redis.call('GET',KEYS[3])~=ARGV[2] then return 0 end
            redis.call('SET',KEYS[3],ARGV[3]); redis.call('SREM',KEYS[4],ARGV[4]); redis.call('SADD',KEYS[5],ARGV[4])
            redis.call('DEL',KEYS[1]); redis.call('ZREM',KEYS[2],ARGV[4])
            return 1
            """;

    private static final String RETRY_SCRIPT = """
            local types={ 'hash','zset','string','set','set','zset','hash' }
            for i=1,7 do local t=redis.call('TYPE',KEYS[i]).ok; if t~='none' and t~=types[i] then return -1 end end
            if redis.call('HGET',KEYS[1],'token')~=ARGV[1] then return 0 end
            if redis.call('HGET',KEYS[1],'revision')~=ARGV[7] then return 0 end
            local time=redis.call('TIME'); local now=tonumber(time[1])*1000+math.floor(tonumber(time[2])/1000)
            if tonumber(redis.call('HGET',KEYS[1],'leaseUntil') or '0')<=now then return 0 end
            if redis.call('GET',KEYS[3])~=ARGV[2] then return 0 end
            local target=redis.call('HGET',KEYS[1],'queue'); if not target or target=='' then return -2 end
            redis.call('SET',KEYS[3],ARGV[3]); redis.call('SREM',KEYS[4],ARGV[4]); redis.call('SADD',KEYS[5],ARGV[5])
            redis.call('ZADD',KEYS[6],ARGV[6],ARGV[4]); redis.call('HSET',KEYS[7],ARGV[4],target)
            redis.call('DEL',KEYS[1]); redis.call('ZREM',KEYS[2],ARGV[4])
            return 1
            """;

    private static final String DEAD_SCRIPT = """
            local types={ 'hash','zset','string','set','set','list' }
            for i=1,6 do local t=redis.call('TYPE',KEYS[i]).ok; if t~='none' and t~=types[i] then return -1 end end
            if redis.call('HGET',KEYS[1],'token')~=ARGV[1] then return 0 end
            if redis.call('HGET',KEYS[1],'revision')~=ARGV[6] then return 0 end
            local time=redis.call('TIME'); local now=tonumber(time[1])*1000+math.floor(tonumber(time[2])/1000)
            if tonumber(redis.call('HGET',KEYS[1],'leaseUntil') or '0')<=now then return 0 end
            if redis.call('GET',KEYS[3])~=ARGV[2] then return 0 end
            redis.call('SET',KEYS[3],ARGV[3]); redis.call('SREM',KEYS[4],ARGV[4]); redis.call('SADD',KEYS[5],ARGV[5])
            redis.call('LPUSH',KEYS[6],ARGV[4]); redis.call('DEL',KEYS[1]); redis.call('ZREM',KEYS[2],ARGV[4])
            return 1
            """;

    private static final String SELECT_EXPIRED_SCRIPT = """
            local zt=redis.call('TYPE',KEYS[1]).ok; local ct=redis.call('TYPE',KEYS[2]).ok
            if (zt~='none' and zt~='zset') or (ct~='none' and ct~='string') then return {'-1'} end
            local tm=redis.call('TIME'); local now=tonumber(tm[1])*1000+math.floor(tonumber(tm[2])/1000)
            local cursor=redis.call('GET',KEYS[2]) or '0'
            if not string.match(cursor,'^%d+$') then return {'-1'} end
            local scan=redis.call('ZSCAN',KEYS[1],cursor,'COUNT',ARGV[1])
            local next=scan[1]
            redis.call('SET',KEYS[2],next)
            local out={next}; local pairs=scan[2]; local added=0
            for i=1,#pairs,2 do
              if added>=tonumber(ARGV[1]) then break end
              if tonumber(pairs[i+1])<=now then table.insert(out,pairs[i]); added=added+1 end
            end
            return out
            """;

    private static final String RECOVER_SCRIPT = RedisPriorityQueueStore.enqueueFunctionLua() + """
            local types={ 'hash','zset','string','set','set','stream','zset','hash','set' }
            for i=1,9 do local t=redis.call('TYPE',KEYS[i]).ok; if t~='none' and t~=types[i] then return -1 end end
            if redis.call('HGET',KEYS[1],'token')~=ARGV[1] then return 0 end
            if redis.call('HGET',KEYS[1],'revision')~=ARGV[6] then return 0 end
            local time=redis.call('TIME'); local now=tonumber(time[1])*1000+math.floor(tonumber(time[2])/1000)
            if tonumber(redis.call('HGET',KEYS[1],'leaseUntil') or '0')>now then return 0 end
            if redis.call('GET',KEYS[3])~=ARGV[2] then return 0 end
            local target=redis.call('HGET',KEYS[1],'queue'); if not target or target=='' then return -2 end
            local ok,data=pcall(cjson.decode,ARGV[3]); if not ok or type(data)~='table' then return -1 end
            redis.call('SADD',KEYS[9],target)
            redis.call('SET',KEYS[3],ARGV[3]); redis.call('SREM',KEYS[4],ARGV[4]); redis.call('SADD',KEYS[5],ARGV[5])
            redis.call('DEL',KEYS[1]); redis.call('ZREM',KEYS[2],ARGV[4])
            enqueuePriority(KEYS[6],KEYS[7],KEYS[8],KEYS[9],target,ARGV[4],tonumber(data.priority or 0),true)
            return 1
            """;

    private final RedisClient client;
    private final JobSerializer serializer;
    private final String recoveryCursorKey;

    public RedisJobClaimStore(RedisClient client, JobSerializer serializer) {
        this(client, serializer, RECOVERY_CURSOR_KEY);
    }

    RedisJobClaimStore(RedisClient client, JobSerializer serializer, String recoveryCursorKey) {
        this.client = Objects.requireNonNull(client);
        this.serializer = Objects.requireNonNull(serializer);
        if (recoveryCursorKey == null || recoveryCursorKey.isBlank()) {
            throw new IllegalArgumentException("Recovery cursor key cannot be blank");
        }
        this.recoveryCursorKey = recoveryCursorKey;
    }

    @Override
    public Optional<JobClaim> claimNext(String queueName, String workerId, Duration lease) {
        requireQueue(queueName); requireText(workerId, "Worker id"); requireDuration(lease);
        try {
            RedisPriorityQueueStore.migrateLegacyQueue(client, queueName);
            List<String> candidates = client.zrange(RedisPriorityQueueStore.queueKey(queueName), 0, 0);
            for (String queueMember : candidates) {
                int separator = queueMember.lastIndexOf(':');
                if (separator < 0 || separator == queueMember.length() - 1) continue;
                JobId id = JobId.fromString(queueMember.substring(separator + 1));
                String rawId = id.toString();
                String member = client.hget(RedisPriorityQueueStore.membersKey(queueName), rawId);
                String currentJson = client.get(JOB_PREFIX + rawId);
                if (member != null && !member.equals(queueMember)) continue;
                Job current = currentJson == null ? null : serializer.deserialize(currentJson);
                if (current != null && !current.id().equals(id)) continue;
                String token = UUID.randomUUID().toString();
                Job processing = current != null && current.status() == JobStatus.QUEUED
                        ? current.withStatus(JobStatus.PROCESSING).withRevision(Math.addExact(current.revision(), 1))
                        : current;
                String replacement = processing == null ? "" : serializer.serialize(processing);
                String claimKey = claimKey(rawId);
                Object result = client.eval(CLAIM_SCRIPT,
                        List.of(RedisPriorityQueueStore.queueKey(queueName),
                                RedisPriorityQueueStore.membersKey(queueName), JOB_PREFIX + rawId,
                                statusKey(JobStatus.QUEUED), statusKey(JobStatus.PROCESSING),
                                claimKey, LEASES_KEY),
                                List.of(rawId, queueMember, currentJson == null ? "" : currentJson, replacement,
                                token, queueName, Long.toString(lease.toMillis()), workerId,
                                Long.toString(current == null ? 1L : current.retryCount() + 1L),
                                Long.toString(processing == null ? 0 : processing.revision())));
                List<?> values = (List<?>) result;
                long code = ((Number) values.get(0)).longValue();
                if (code == -1) throw new WorkerException("Incompatible Redis key types during claim");
                if (code == 1) {
                    long expiry = ((Number) values.get(1)).longValue();
                    return Optional.of(new JobClaim(processing, queueName, workerId, token,
                            current.retryCount() + 1L, Instant.ofEpochMilli(expiry)));
                }
            }
            return Optional.empty();
        } catch (JedisException | SerializationException e) {
            throw new WorkerException("Redis failure while claiming a Job", e);
        }
    }

    @Override
    public boolean renew(JobClaim claim, Duration lease) {
        requireDuration(lease);
        try {
            return code(client.eval(RENEW_SCRIPT, List.of(claimKey(claim.job().id().toString()), LEASES_KEY),
                    List.of(claim.token(), Long.toString(lease.toMillis()), claim.job().id().toString(),
                            Long.toString(claim.job().revision())))) == 1;
        } catch (JedisException e) { throw new WorkerException("Redis failure while renewing a Job claim", e); }
    }

    @Override
    public void complete(JobClaim claim, Job completed) {
        validateDisposition(claim, completed, JobStatus.COMPLETED);
        disposition(COMPLETE_SCRIPT, claim, completed, List.of(statusKey(JobStatus.PROCESSING), statusKey(JobStatus.COMPLETED)));
    }

    @Override
    public void retry(JobClaim claim, Job retrying, Instant dueAt) {
        Objects.requireNonNull(dueAt, "Due time cannot be null");
        validateDisposition(claim, retrying, JobStatus.RETRYING);
        long score = exactMillis(dueAt);
        disposition(RETRY_SCRIPT, claim, retrying, List.of(statusKey(JobStatus.PROCESSING),
                statusKey(JobStatus.RETRYING), RedisJobScheduler.SCHEDULED_KEY, RedisJobScheduler.TARGETS_KEY),
                Long.toString(score));
    }

    @Override
    public void deadLetter(JobClaim claim, Job dead) {
        validateDisposition(claim, dead, JobStatus.DEAD);
        disposition(DEAD_SCRIPT, claim, dead, List.of(statusKey(JobStatus.PROCESSING),
                statusKey(JobStatus.DEAD), DLQ_KEY));
    }

    private void disposition(String script, JobClaim claim, Job replacement, List<String> extraKeys, String... extraArgs) {
        Objects.requireNonNull(claim); Objects.requireNonNull(replacement);
        String id = claim.job().id().toString();
        try {
            String current = serializer.serialize(claim.job());
            String next = serializer.serialize(replacement);
            List<String> keys = new java.util.ArrayList<>(List.of(claimKey(id), LEASES_KEY, JOB_PREFIX + id));
            keys.addAll(extraKeys);
            List<String> args = new java.util.ArrayList<>(List.of(claim.token(), current, next, id,
                    replacement.status().name()));
            args.addAll(List.of(extraArgs));
            args.add(Long.toString(claim.job().revision()));
            Object result = client.eval(script, keys, args);
            checkDisposition(code(result));
        } catch (JedisException | SerializationException e) {
            throw new WorkerException("Redis failure while committing a claimed Job outcome", e);
        }
    }

    @Override
    public int recoverExpired(int limit) {
        if (limit <= 0) throw new IllegalArgumentException("Recovery limit must be positive");
        // Candidate selection and per-claim revalidation use Redis server time. The limit bounds
        // work per scheduler pass; stale candidates are harmlessly revisited/advanced next pass.
        try {
            Object batch = client.eval(SELECT_EXPIRED_SCRIPT, List.of(LEASES_KEY, recoveryCursorKey),
                    List.of(Integer.toString(limit)));
            if (!(batch instanceof List<?> values) || values.isEmpty()) {
                throw new WorkerException("Redis returned an invalid expired-claim batch");
            }
            if ("-1".equals(values.get(0).toString())) {
                throw new WorkerException("Expired-claim recovery keys have incompatible types");
            }
            List<String> ids = new java.util.ArrayList<>();
            for (int index = 1; index < values.size(); index++) ids.add((String) values.get(index));
            int recovered = 0;
            for (String id : ids) {
                String claimKey = claimKey(id);
                List<String> data = client.hmget(claimKey, "token", "queue");
                if (data.size() < 2 || data.get(0) == null || data.get(1) == null) continue;
                String token = data.get(0);
                String json = client.get(JOB_PREFIX + id);
                if (json == null) continue;
                Job job;
                try { job = serializer.deserialize(json); }
                catch (SerializationException malformed) { continue; }
                if (job.status() != JobStatus.PROCESSING || !job.id().toString().equals(id)) continue;
                Job queued = job.withExpiredClaimRecovery().withRevision(Math.addExact(job.revision(), 1));
                String queuedJson = serializer.serialize(queued);
                List<String> keys = List.of(claimKey, LEASES_KEY, JOB_PREFIX + id,
                        statusKey(JobStatus.PROCESSING), statusKey(JobStatus.QUEUED),
                        RedisPriorityQueueStore.sequenceKey(data.get(1)), RedisPriorityQueueStore.queueKey(data.get(1)),
                        RedisPriorityQueueStore.membersKey(data.get(1)), RedisPriorityQueueStore.queueRegistryKey());
                Object response = client.eval(RECOVER_SCRIPT, keys,
                        List.of(token, json, queuedJson, id, JobStatus.QUEUED.name(),
                                Long.toString(job.revision())));
                long result = code(response);
                if (result == -1) throw new WorkerException("Incompatible Redis key types while recovering claims");
                if (result == -2) continue; // Invalid destination is retained for operator repair.
                if (result == 1) recovered++;
            }
            return recovered;
        } catch (JedisException | SerializationException e) {
            throw new WorkerException("Redis failure while recovering expired claims", e);
        }
    }

    private void disposition(String script, JobClaim claim, Job replacement, List<String> keysTail) {
        String id = claim.job().id().toString();
        try {
            List<String> keys = new java.util.ArrayList<>(List.of(claimKey(id), LEASES_KEY, JOB_PREFIX + id));
            keys.addAll(keysTail);
            List<String> args = List.of(claim.token(), serializer.serialize(claim.job()),
                    serializer.serialize(replacement), id, replacement.status().name(),
                    Long.toString(claim.job().revision()));
            checkDisposition(code(client.eval(script, keys, args)));
        } catch (JedisException | SerializationException e) {
            throw new WorkerException("Redis failure while committing a claimed Job outcome", e);
        }
    }

    private static void checkDisposition(long result) {
        if (result == 0) throw new WorkerException("Job claim ownership was lost");
        if (result < 0) throw new WorkerException("Incompatible Redis key types during Job disposition");
    }
    private static void validateDisposition(JobClaim claim, Job replacement, JobStatus expectedStatus) {
        Objects.requireNonNull(claim, "Job claim cannot be null");
        Objects.requireNonNull(replacement, "Replacement Job cannot be null");
        if (!claim.job().id().equals(replacement.id()) || replacement.status() != expectedStatus
                || replacement.revision() != Math.addExact(claim.job().revision(), 1)) {
            throw new IllegalArgumentException("Claim disposition must preserve Job identity and increment revision once");
        }
    }
    private static long code(Object result) { return ((Number) result).longValue(); }
    private static String claimKey(String id) { return CLAIM_PREFIX + id; }
    private static String statusKey(JobStatus status) { return STATUS_PREFIX + status.name(); }
    private static long exactMillis(Instant at) {
        long value = at.toEpochMilli();
        if (value < -MAX_EXACT_SCORE || value > MAX_EXACT_SCORE) throw new IllegalArgumentException("Instant outside Redis score range");
        return value;
    }
    private static void requireDuration(Duration duration) {
        Objects.requireNonNull(duration, "Lease cannot be null");
        if (duration.isZero() || duration.isNegative() || duration.toMillis() == 0 || duration.toMillis() > Duration.ofMinutes(10).toMillis())
            throw new IllegalArgumentException("Lease must be between 1 ms and 10 minutes");
    }
    private static void requireQueue(String value) {
        requireText(value, "Queue");
    }
    private static void requireText(String value, String label) {
        if (value == null || value.isBlank()) throw new IllegalArgumentException(label + " cannot be blank");
    }
}
