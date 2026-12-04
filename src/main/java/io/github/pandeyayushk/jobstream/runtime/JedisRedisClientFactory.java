package io.github.pandeyayushk.jobstream.runtime;

import io.github.pandeyayushk.jobstream.config.RedisConfig;
import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.RedisClient;

import java.util.Objects;

/** Creates a standalone Jedis client with credentials and bounded connect/command timeouts. */
public final class JedisRedisClientFactory implements RedisClientFactory {
    @Override
    public RedisClient create(RedisConfig config) {
        Objects.requireNonNull(config, "Redis config cannot be null");
        DefaultJedisClientConfig.Builder clientConfig = DefaultJedisClientConfig.builder()
                .connectionTimeoutMillis(Math.toIntExact(config.connectTimeout().toMillis()))
                .socketTimeoutMillis(Math.toIntExact(config.commandTimeout().toMillis()));
        if (config.password() != null) clientConfig.password(config.password());

        return RedisClient.builder()
                .hostAndPort(config.host(), config.port())
                .clientConfig(clientConfig.build())
                .build();
    }
}
