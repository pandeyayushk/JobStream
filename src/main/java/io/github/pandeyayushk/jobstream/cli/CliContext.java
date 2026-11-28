package io.github.pandeyayushk.jobstream.cli;

import io.github.pandeyayushk.jobstream.api.ApiManagementDependencies;
import io.github.pandeyayushk.jobstream.api.JobStreamApiServer;
import io.github.pandeyayushk.jobstream.api.RedisReadinessCheck;
import io.github.pandeyayushk.jobstream.config.ApiConfig;
import io.github.pandeyayushk.jobstream.config.RedisConfig;
import io.github.pandeyayushk.jobstream.metrics.JobMetrics;
import io.github.pandeyayushk.jobstream.metrics.ProcessLocalJobMetrics;
import io.github.pandeyayushk.jobstream.persistence.JobRepository;
import io.github.pandeyayushk.jobstream.persistence.RedisJobRepository;
import io.github.pandeyayushk.jobstream.queue.JobQueue;
import io.github.pandeyayushk.jobstream.queue.QueueCoordinator;
import io.github.pandeyayushk.jobstream.queue.QueueCoordinatorImp;
import io.github.pandeyayushk.jobstream.queue.QueueRegistry;
import io.github.pandeyayushk.jobstream.queue.RedisJobQueue;
import io.github.pandeyayushk.jobstream.queue.RedisJobSubmissionStore;
import io.github.pandeyayushk.jobstream.queue.RedisQueueRegistry;
import io.github.pandeyayushk.jobstream.retry.DeadLetterQueue;
import io.github.pandeyayushk.jobstream.retry.RedisDeadLetterQueue;
import io.github.pandeyayushk.jobstream.serialization.JacksonJsonCodec;
import io.github.pandeyayushk.jobstream.serialization.JacksonJobSerializer;
import io.github.pandeyayushk.jobstream.serialization.JobSerializer;
import io.github.pandeyayushk.jobstream.worker.RedisWorkerRegistry;
import io.github.pandeyayushk.jobstream.worker.WorkerConfig;
import io.github.pandeyayushk.jobstream.worker.WorkerRegistry;
import redis.clients.jedis.RedisClient;

import java.util.Objects;

public final class CliContext implements AutoCloseable {

    private final RedisConfig redisConfig;
    private final JobMetrics jobMetrics = new ProcessLocalJobMetrics();

    private RedisClient client;
    private JobRepository jobRepository;
    private QueueCoordinator queueCoordinator;
    private JobQueue jobQueue;
    private WorkerRegistry workerRegistry;
    private DeadLetterQueue deadLetterQueue;
    private RedisQueueRegistry queueRegistry;

    public CliContext(String host, int port) {
        this(host, port, null);
    }

    public CliContext(String host, int port, String password) {
        this(legacyCliRedisConfig(host, port, password));
    }

    private static RedisConfig legacyCliRedisConfig(String host, int port, String password) {
        if (host == null || host.isBlank()) {
            throw new IllegalArgumentException("Redis host cannot be null or blank");
        }
        if (port < 1 || port > 65535) {
            throw new IllegalArgumentException("Redis port is outside TCP range");
        }
        return new RedisConfig(host, port, password);
    }

    public CliContext(RedisConfig redisConfig) {
        this.redisConfig = Objects.requireNonNull(redisConfig, "Redis config cannot be null");
    }

    public RedisConfig redisConfig() {
        return redisConfig;
    }

    public JobRepository jobRepository() {
        initialize();
        return jobRepository;
    }

    public QueueCoordinator queueCoordinator() {
        initialize();
        return queueCoordinator;
    }

    public JobQueue jobQueue() {
        initialize();
        return jobQueue;
    }

    public WorkerRegistry workerRegistry() {
        initialize();
        return workerRegistry;
    }

    public DeadLetterQueue deadLetterQueue() {
        initialize();
        return deadLetterQueue;
    }

    public QueueRegistry queueRegistry() {
        initialize();
        return queueRegistry;
    }

    /** Backfills legacy queue names before the API can serve inspection requests. */
    public JobStreamApiServer startApiServer(ApiConfig apiConfig) {
        Objects.requireNonNull(apiConfig, "API config cannot be null");
        JobStreamApiServer server = null;
        try {
            initialize();
            long newlyRegistered = queueRegistry.backfillExistingQueues();
            java.util.logging.Logger.getLogger(CliContext.class.getName()).info(
                    "Queue registry startup backfill completed (new queues: " + newlyRegistered + ")"
            );

            ApiManagementDependencies dependencies = new ApiManagementDependencies(
                    queueCoordinator, jobRepository, queueRegistry, jobQueue, workerRegistry,
                    deadLetterQueue, jobMetrics
            );
            server = new JobStreamApiServer(
                    apiConfig, new RedisReadinessCheck(redisConfig), JacksonJsonCodec.shared(), dependencies
            );
            server.start();
            return server;
        } catch (RuntimeException e) {
            if (server != null) server.close();
            try {
                close();
            } catch (RuntimeException closeFailure) {
                e.addSuppressed(closeFailure);
            }
            throw e;
        }
    }

    public JobMetrics jobMetrics() {
        return jobMetrics;
    }

    private synchronized void initialize() {
        if (client != null) {
            return;
        }

        RedisClient created = RedisClient.create(
                redisConfig.host(), redisConfig.port(), null, redisConfig.password()
        );

        try {
            JobSerializer serializer = new JacksonJobSerializer();

            jobRepository = new RedisJobRepository(
                    created,
                    serializer
            );

            RedisJobSubmissionStore submissionStore =
                    new RedisJobSubmissionStore(
                            created,
                            serializer
                    );

            queueCoordinator = new QueueCoordinatorImp(submissionStore, jobMetrics);
            jobQueue = new RedisJobQueue(created);
            workerRegistry = new RedisWorkerRegistry(
                    created,
                    WorkerConfig.defaults().heartbeatTtl()
            );
            deadLetterQueue = new RedisDeadLetterQueue(
                    created,
                    serializer,
                    jobMetrics
            );
            queueRegistry = new RedisQueueRegistry(created);
            client = created;
        } catch (RuntimeException e) {
            try {
                created.close();
            } catch (RuntimeException closeFailure) {
                e.addSuppressed(closeFailure);
            }
            jobRepository = null;
            queueCoordinator = null;
            jobQueue = null;
            workerRegistry = null;
            deadLetterQueue = null;
            queueRegistry = null;
            throw e;
        }
    }

    @Override
    public synchronized void close() {
        RedisClient closing = client;
        client = null;
        jobRepository = null;
        queueCoordinator = null;
        jobQueue = null;
        workerRegistry = null;
        deadLetterQueue = null;
        queueRegistry = null;
        if (closing != null) closing.close();
    }
}
