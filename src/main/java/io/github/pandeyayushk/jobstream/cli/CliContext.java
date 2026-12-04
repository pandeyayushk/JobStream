package io.github.pandeyayushk.jobstream.cli;

import io.github.pandeyayushk.jobstream.api.ApiManagementDependencies;
import io.github.pandeyayushk.jobstream.api.JobStreamApiServer;
import io.github.pandeyayushk.jobstream.api.RedisReadinessCheck;
import io.github.pandeyayushk.jobstream.config.ApiConfig;
import io.github.pandeyayushk.jobstream.config.RedisConfig;
import io.github.pandeyayushk.jobstream.config.RuntimeConfig;
import io.github.pandeyayushk.jobstream.metrics.JobMetrics;
import io.github.pandeyayushk.jobstream.metrics.ProcessLocalJobMetrics;
import io.github.pandeyayushk.jobstream.persistence.JobRepository;
import io.github.pandeyayushk.jobstream.persistence.RedisJobRepository;
import io.github.pandeyayushk.jobstream.queue.JobQueue;
import io.github.pandeyayushk.jobstream.queue.QueueCoordinator;
import io.github.pandeyayushk.jobstream.queue.QueueCoordinatorImp;
import io.github.pandeyayushk.jobstream.queue.DelayedJobSubmissionStore;
import io.github.pandeyayushk.jobstream.queue.QueueRegistry;
import io.github.pandeyayushk.jobstream.queue.RedisJobQueue;
import io.github.pandeyayushk.jobstream.queue.RedisJobSubmissionStore;
import io.github.pandeyayushk.jobstream.queue.RedisQueueRegistry;
import io.github.pandeyayushk.jobstream.retry.DeadLetterQueue;
import io.github.pandeyayushk.jobstream.retry.RedisDeadLetterQueue;
import io.github.pandeyayushk.jobstream.schedule.RedisDelayedJobSubmissionStore;
import io.github.pandeyayushk.jobstream.runtime.JedisRedisClientFactory;
import io.github.pandeyayushk.jobstream.runtime.RedisApplicationComposition;
import io.github.pandeyayushk.jobstream.runtime.RedisClientFactory;
import io.github.pandeyayushk.jobstream.runtime.RedisConnectivityCheck;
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
    private final RuntimeConfig runtimeConfig;
    private final JobMetrics jobMetrics = new ProcessLocalJobMetrics();

    private final RedisClientFactory redisClientFactory;
    private final RedisConnectivityCheck connectivityCheck;
    private RedisApplicationComposition composition;
    private JobRepository jobRepository;
    private QueueCoordinator queueCoordinator;
    private JobQueue jobQueue;
    private WorkerRegistry workerRegistry;
    private DeadLetterQueue deadLetterQueue;
    private RedisQueueRegistry queueRegistry;
    private JobStreamApiServer apiServer;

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
        this(RuntimeConfig.defaults(Objects.requireNonNull(redisConfig, "Redis config cannot be null")));
    }

    public CliContext(RuntimeConfig runtimeConfig) {
        this(runtimeConfig, new JedisRedisClientFactory(), RedisConnectivityCheck.ping());
    }

    CliContext(RuntimeConfig runtimeConfig, RedisClientFactory redisClientFactory,
               RedisConnectivityCheck connectivityCheck) {
        this.runtimeConfig = Objects.requireNonNull(runtimeConfig, "Runtime config cannot be null");
        this.redisConfig = runtimeConfig.redis();
        this.redisClientFactory = Objects.requireNonNull(redisClientFactory, "Redis client factory cannot be null");
        this.connectivityCheck = Objects.requireNonNull(connectivityCheck, "Connectivity check cannot be null");
    }

    public RedisConfig redisConfig() {
        return redisConfig;
    }

    public RuntimeConfig runtimeConfig() {
        return runtimeConfig;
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
    public synchronized JobStreamApiServer startApiServer(ApiConfig apiConfig) {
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
                    apiConfig, new RedisReadinessCheck(redisConfig), JacksonJsonCodec.shared(), dependencies,
                    runtimeConfig.apiAuthentication()
            );
            server.start();
            apiServer = server;
            return server;
        } catch (RuntimeException | Error e) {
            if (server != null) {
                try {
                    server.close();
                } catch (RuntimeException | Error closeFailure) {
                    e.addSuppressed(closeFailure);
                }
            }
            try {
                close();
            } catch (RuntimeException | Error closeFailure) {
                e.addSuppressed(closeFailure);
            }
            throw e;
        }
    }

    public JobMetrics jobMetrics() {
        return jobMetrics;
    }

    private synchronized void initialize() {
        if (composition != null) {
            return;
        }

        RedisApplicationComposition opened = RedisApplicationComposition.open(
                redisConfig, redisClientFactory, connectivityCheck
        );
        RedisClient created = opened.client();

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

            DelayedJobSubmissionStore delayedSubmissionStore =
                    new RedisDelayedJobSubmissionStore(created, serializer);

            queueCoordinator = new QueueCoordinatorImp(submissionStore, delayedSubmissionStore, jobMetrics);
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
            composition = opened;
        } catch (RuntimeException | Error e) {
            try {
                opened.close();
            } catch (RuntimeException | Error closeFailure) {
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
        JobStreamApiServer server = apiServer;
        apiServer = null;
        RedisApplicationComposition closing = composition;
        composition = null;
        jobRepository = null;
        queueCoordinator = null;
        jobQueue = null;
        workerRegistry = null;
        deadLetterQueue = null;
        queueRegistry = null;
        Throwable failure = null;
        if (server != null) {
            try {
                server.close();
            } catch (RuntimeException | Error closeFailure) {
                failure = closeFailure;
            }
        }
        if (closing != null) {
            try {
                closing.close();
            } catch (RuntimeException | Error closeFailure) {
                if (failure == null) failure = closeFailure;
                else failure.addSuppressed(closeFailure);
            }
        }
        if (failure instanceof RuntimeException runtimeFailure) throw runtimeFailure;
        if (failure instanceof Error errorFailure) throw errorFailure;
    }
}
