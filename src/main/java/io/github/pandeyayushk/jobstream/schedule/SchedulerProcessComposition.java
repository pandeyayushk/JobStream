package io.github.pandeyayushk.jobstream.schedule;

import io.github.pandeyayushk.jobstream.config.RuntimeConfig;
import io.github.pandeyayushk.jobstream.runtime.JedisRedisClientFactory;
import io.github.pandeyayushk.jobstream.runtime.RedisApplicationComposition;
import io.github.pandeyayushk.jobstream.runtime.RedisClientFactory;
import io.github.pandeyayushk.jobstream.runtime.RedisConnectivityCheck;
import io.github.pandeyayushk.jobstream.serialization.JacksonJobSerializer;
import io.github.pandeyayushk.jobstream.serialization.JobSerializer;
import redis.clients.jedis.RedisClient;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

/** Owns scheduler-process Redis resources; the constructed scheduler services borrow the client. */
public final class SchedulerProcessComposition implements AutoCloseable {
    private final AutoCloseable redisComposition;
    private final JobScheduler scheduler;
    private final SchedulerPoller poller;
    private final AtomicBoolean closed = new AtomicBoolean();

    private SchedulerProcessComposition(AutoCloseable redisComposition,
                                       JobScheduler scheduler, SchedulerPoller poller) {
        this.redisComposition = redisComposition;
        this.scheduler = scheduler;
        this.poller = poller;
    }

    public static SchedulerProcessComposition open(RuntimeConfig config) {
        return open(config, new JedisRedisClientFactory(), RedisConnectivityCheck.ping());
    }

    static SchedulerProcessComposition open(RuntimeConfig config, RedisClientFactory clientFactory,
                                            RedisConnectivityCheck connectivityCheck) {
        Objects.requireNonNull(config, "Runtime config cannot be null");
        RedisApplicationComposition redis = RedisApplicationComposition.open(
                config.redis(), clientFactory, connectivityCheck);
        return create(redis, redis.client(), client -> {
            JobSerializer serializer = new JacksonJobSerializer();
            JobScheduler scheduler = new RedisJobScheduler(client, serializer);
            SchedulerPoller poller = new RedisSchedulerPoller(client, serializer);
            return new Components(scheduler, poller);
        });
    }

    static SchedulerProcessComposition create(AutoCloseable owner, RedisClient client,
                                              ComponentsFactory componentsFactory) {
        Objects.requireNonNull(owner, "Scheduler resource owner cannot be null");
        Objects.requireNonNull(client, "Redis client cannot be null");
        Objects.requireNonNull(componentsFactory, "Scheduler components factory cannot be null");
        try {
            Components components = Objects.requireNonNull(componentsFactory.create(client),
                    "Scheduler components factory returned null");
            return new SchedulerProcessComposition(owner, components.scheduler(), components.poller());
        } catch (RuntimeException | Error startupFailure) {
            try {
                owner.close();
            } catch (RuntimeException | Error cleanupFailure) {
                startupFailure.addSuppressed(cleanupFailure);
            } catch (Exception cleanupFailure) {
                startupFailure.addSuppressed(cleanupFailure);
            }
            throw startupFailure;
        }
    }

    public JobScheduler scheduler() {
        return scheduler;
    }

    public SchedulerPoller poller() {
        return poller;
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) return;
        try {
            redisComposition.close();
        } catch (RuntimeException | Error e) {
            throw e;
        } catch (Exception e) {
            throw new SchedulerRuntimeException("Failed to close scheduler composition", e);
        }
    }

    @FunctionalInterface
    interface ComponentsFactory {
        Components create(RedisClient client);
    }

    record Components(JobScheduler scheduler, SchedulerPoller poller) {
        Components {
            Objects.requireNonNull(scheduler, "Scheduler cannot be null");
            Objects.requireNonNull(poller, "Scheduler poller cannot be null");
        }
    }
}
