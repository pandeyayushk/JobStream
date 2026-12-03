package io.github.pandeyayushk.jobstream.runtime;

import io.github.pandeyayushk.jobstream.config.RedisConfig;
import redis.clients.jedis.RedisClient;

import java.util.Objects;
import java.util.function.Consumer;

/** Owns one application Redis client and verifies connectivity before exposing it to services. */
public final class RedisApplicationComposition implements AutoCloseable {
    private final RedisClient client;
    private final Consumer<RedisClient> closeAction;
    private boolean closed;

    private RedisApplicationComposition(RedisClient client, Consumer<RedisClient> closeAction) {
        this.client = client;
        this.closeAction = closeAction;
    }

    public static RedisApplicationComposition open(RedisConfig config) {
        return open(config, new JedisRedisClientFactory(), RedisConnectivityCheck.ping());
    }

    public static RedisApplicationComposition open(
            RedisConfig config,
            RedisClientFactory factory,
            RedisConnectivityCheck connectivityCheck
    ) {
        return open(config, factory, connectivityCheck, RedisClient::close);
    }

    static RedisApplicationComposition open(
            RedisConfig config,
            RedisClientFactory factory,
            RedisConnectivityCheck connectivityCheck,
            Consumer<RedisClient> closeAction
    ) {
        Objects.requireNonNull(config, "Redis config cannot be null");
        Objects.requireNonNull(factory, "Redis client factory cannot be null");
        Objects.requireNonNull(connectivityCheck, "Connectivity check cannot be null");
        Objects.requireNonNull(closeAction, "Redis close action cannot be null");

        RedisClient client = Objects.requireNonNull(factory.create(config), "Redis client factory returned null");
        RedisApplicationComposition composition = new RedisApplicationComposition(client, closeAction);
        try {
            connectivityCheck.check(client);
            return composition;
        } catch (RuntimeException | Error startupFailure) {
            try {
                composition.close();
            } catch (RuntimeException | Error cleanupFailure) {
                startupFailure.addSuppressed(cleanupFailure);
            }
            throw startupFailure;
        }
    }

    public synchronized RedisClient client() {
        if (closed) throw new IllegalStateException("Redis application composition is closed");
        return client;
    }

    @Override
    public synchronized void close() {
        if (closed) return;
        closed = true;
        closeAction.accept(client);
    }
}
