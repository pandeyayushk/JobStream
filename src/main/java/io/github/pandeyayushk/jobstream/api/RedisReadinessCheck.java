package io.github.pandeyayushk.jobstream.api;

import io.github.pandeyayushk.jobstream.config.RedisConfig;
import io.github.pandeyayushk.jobstream.runtime.JedisRedisClientFactory;
import io.github.pandeyayushk.jobstream.runtime.RedisClientFactory;
import io.github.pandeyayushk.jobstream.runtime.RedisConnectivityCheck;
import redis.clients.jedis.RedisClient;

import java.util.Objects;

/** Performs an authenticated Redis PING using the application's Redis configuration. */
public final class RedisReadinessCheck implements ReadinessCheck {
    private final RedisConfig config;
    private final RedisClientFactory clientFactory;
    private final RedisConnectivityCheck connectivityCheck;

    public RedisReadinessCheck(RedisConfig config) {
        this(config, new JedisRedisClientFactory(), RedisConnectivityCheck.ping());
    }

    public RedisReadinessCheck(RedisConfig config, RedisClientFactory clientFactory,
                               RedisConnectivityCheck connectivityCheck) {
        this.config = Objects.requireNonNull(config, "Redis config cannot be null");
        this.clientFactory = Objects.requireNonNull(clientFactory, "Redis client factory cannot be null");
        this.connectivityCheck = Objects.requireNonNull(connectivityCheck, "Connectivity check cannot be null");
    }

    @Override
    public void check() {
        try (RedisClient client = clientFactory.create(config)) {
            connectivityCheck.check(client);
        }
    }
}
