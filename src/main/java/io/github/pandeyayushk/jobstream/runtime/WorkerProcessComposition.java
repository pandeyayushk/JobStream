package io.github.pandeyayushk.jobstream.runtime;

import io.github.pandeyayushk.jobstream.config.RuntimeConfig;
import io.github.pandeyayushk.jobstream.executor.DefaultExecutorRegistry;
import io.github.pandeyayushk.jobstream.executor.ExecutorRegistry;
import io.github.pandeyayushk.jobstream.executor.JobExecutorProvider;
import io.github.pandeyayushk.jobstream.executor.JobExecutorRegistration;
import io.github.pandeyayushk.jobstream.metrics.JobMetrics;
import io.github.pandeyayushk.jobstream.metrics.ProcessLocalJobMetrics;
import io.github.pandeyayushk.jobstream.persistence.RedisJobRepository;
import io.github.pandeyayushk.jobstream.queue.RedisJobQueue;
import io.github.pandeyayushk.jobstream.retry.ExponentialBackoffRetryPolicy;
import io.github.pandeyayushk.jobstream.retry.RedisDeadLetterQueue;
import io.github.pandeyayushk.jobstream.runtime.RedisApplicationComposition;
import io.github.pandeyayushk.jobstream.serialization.JacksonJobSerializer;
import io.github.pandeyayushk.jobstream.worker.RedisJobClaimStore;
import io.github.pandeyayushk.jobstream.worker.RedisWorkerRegistry;
import io.github.pandeyayushk.jobstream.worker.Worker;
import io.github.pandeyayushk.jobstream.worker.WorkerConfig;
import io.github.pandeyayushk.jobstream.worker.WorkerId;
import redis.clients.jedis.RedisClient;

import java.time.Duration;
import java.util.Collection;
import java.util.Objects;
import java.util.ServiceConfigurationError;
import java.util.ServiceLoader;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.logging.Level;
import java.util.logging.Logger;

/** Owns the Worker process's single application Redis client and composes its borrowed services. */
public final class WorkerProcessComposition implements AutoCloseable {
    private static final Logger LOGGER = Logger.getLogger(WorkerProcessComposition.class.getName());
    private static final Duration RETRY_BASE = Duration.ofSeconds(1);
    private static final Duration RETRY_MAX = Duration.ofMinutes(5);

    private final RedisApplicationComposition redis;
    private final Worker worker;
    private final WorkerId workerId;
    private final AtomicBoolean closed = new AtomicBoolean();

    private WorkerProcessComposition(RedisApplicationComposition redis, Worker worker, WorkerId workerId) {
        this.redis = redis;
        this.worker = worker;
        this.workerId = workerId;
    }

    public static WorkerProcessComposition open(RuntimeConfig config) {
        return open(config, loadExecutorRegistry(Thread.currentThread().getContextClassLoader()));
    }

    public static WorkerProcessComposition open(RuntimeConfig config, DefaultExecutorRegistry registry) {
        Objects.requireNonNull(config, "Runtime config cannot be null");
        requireNonEmpty(registry);
        RedisApplicationComposition owner = RedisApplicationComposition.open(config.redis());
        try {
            return compose(config, owner, registry, WorkerId.generate());
        } catch (RuntimeException | Error startupFailure) {
            closeAfterFailure(owner, startupFailure);
            throw startupFailure;
        }
    }

    static WorkerProcessComposition open(RuntimeConfig config, RedisClientFactory clientFactory,
            RedisConnectivityCheck connectivityCheck, DefaultExecutorRegistry registry,
            Consumer<RedisClient> closeAction) {
        Objects.requireNonNull(config, "Runtime config cannot be null");
        requireNonEmpty(registry);
        RedisApplicationComposition owner = RedisApplicationComposition.open(config.redis(), clientFactory,
                connectivityCheck, closeAction);
        try {
            return compose(config, owner, registry, WorkerId.generate());
        } catch (RuntimeException | Error startupFailure) {
            closeAfterFailure(owner, startupFailure);
            throw startupFailure;
        }
    }

    private static WorkerProcessComposition compose(RuntimeConfig config, RedisApplicationComposition owner,
            ExecutorRegistry registry, WorkerId workerId) {
        RedisClient client = owner.client();
        JacksonJobSerializer serializer = new JacksonJobSerializer();
        JobMetrics metrics = new ProcessLocalJobMetrics();
        WorkerConfig defaults = WorkerConfig.defaults();
        WorkerConfig workerConfig = new WorkerConfig(config.worker().queueName(), config.worker().concurrency(),
                defaults.heartbeatInterval(), defaults.heartbeatTtl(), config.worker().shutdownTimeout(),
                defaults.claimLease(), defaults.claimRenewInterval());
        RedisJobQueue queue = new RedisJobQueue(client);
        RedisJobRepository repository = new RedisJobRepository(client, serializer);
        RedisWorkerRegistry workerRegistry = new RedisWorkerRegistry(client, workerConfig.heartbeatTtl());
        RedisDeadLetterQueue deadLetterQueue = new RedisDeadLetterQueue(client, serializer, metrics);
        RedisJobClaimStore claimStore = new RedisJobClaimStore(client, serializer);
        Worker worker = new Worker(workerId, queue, repository, workerRegistry, registry,
                new ExponentialBackoffRetryPolicy(RETRY_BASE, RETRY_MAX), deadLetterQueue,
                workerConfig, metrics, claimStore);
        return new WorkerProcessComposition(owner, worker, workerId);
    }

    public static DefaultExecutorRegistry loadExecutorRegistry(ClassLoader loader) {
        DefaultExecutorRegistry registry = new DefaultExecutorRegistry();
        for (JobExecutorRegistration registration : loadExecutorRegistrations(loader)) {
            registry.register(registration.jobType(), registration.executor());
        }
        requireNonEmpty(registry);
        return registry;
    }

    /** Discovers provider registrations for both Worker dispatch and optional CLI input forms. */
    public static java.util.List<JobExecutorRegistration> loadExecutorRegistrations(ClassLoader loader) {
        Objects.requireNonNull(loader, "ClassLoader cannot be null");
        java.util.List<JobExecutorRegistration> registrations = new java.util.ArrayList<>();
        int providerCount = 0;
        try {
            for (JobExecutorProvider provider : ServiceLoader.load(JobExecutorProvider.class, loader)) {
                providerCount++;
                Collection<JobExecutorRegistration> providerRegistrations;
                try {
                    providerRegistrations = Objects.requireNonNull(provider.executors(), "Provider returned null registrations");
                } catch (RuntimeException providerFailure) {
                    throw new IllegalStateException("JobExecutorProvider failed to provide handlers", providerFailure);
                }
                for (JobExecutorRegistration registration : providerRegistrations) {
                    Objects.requireNonNull(registration, "Provider returned a null handler registration");
                    registrations.add(registration);
                }
            }
        } catch (ServiceConfigurationError serviceFailure) {
            throw new IllegalStateException("Unable to load a JobExecutorProvider from the runtime classpath",
                    serviceFailure);
        }
        if (providerCount == 0) {
            throw new IllegalStateException("No JobExecutorProvider is configured; add an application provider to the runtime classpath");
        }
        if (registrations.isEmpty()) {
            throw new IllegalStateException("Executor registry is empty; refusing to start a Worker");
        }
        // Apply registry validation here so duplicate names fail during discovery, before callers act on it.
        DefaultExecutorRegistry validation = new DefaultExecutorRegistry();
        for (JobExecutorRegistration registration : registrations) {
            validation.register(registration.jobType(), registration.executor());
        }
        return java.util.List.copyOf(registrations);
    }

    private static void requireNonEmpty(DefaultExecutorRegistry registry) {
        Objects.requireNonNull(registry, "Executor registry cannot be null");
        if (registry.size() == 0) {
            throw new IllegalStateException("Executor registry is empty; refusing to start a Worker");
        }
    }

    private static void closeAfterFailure(RedisApplicationComposition owner, Throwable startupFailure) {
        try { owner.close(); }
        catch (RuntimeException | Error cleanupFailure) { startupFailure.addSuppressed(cleanupFailure); }
    }

    public Worker worker() { return worker; }
    public WorkerId workerId() { return workerId; }
    public void start() { worker.start(); }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) return;
        RuntimeException stopFailure = null;
        try { worker.stop(); }
        catch (RuntimeException failure) { stopFailure = failure; }

        if (worker.redisUsersTerminated()) {
            redis.close();
        } else {
            Thread deferredClose = new Thread(() -> {
                worker.awaitRedisUsersTerminated();
                try { redis.close(); }
                catch (RuntimeException closeFailure) {
                    LOGGER.log(Level.WARNING, "Worker Redis cleanup failed ({0})",
                            closeFailure.getClass().getSimpleName());
                }
            }, "jobstream-worker-redis-cleanup-" + workerId);
            deferredClose.setDaemon(true);
            deferredClose.start();
            LOGGER.log(Level.WARNING, "Worker shutdown reached its deadline; Redis stays open until active Redis operations finish");
        }
        if (stopFailure != null) throw stopFailure;
    }
}
