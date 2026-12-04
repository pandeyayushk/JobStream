package io.github.pandeyayushk.jobstream.runtime;

import io.github.pandeyayushk.jobstream.config.RedisConfig;
import redis.clients.jedis.RedisClient;

@FunctionalInterface
public interface RedisClientFactory {
    RedisClient create(RedisConfig config);
}
