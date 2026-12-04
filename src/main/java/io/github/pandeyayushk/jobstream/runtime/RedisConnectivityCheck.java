package io.github.pandeyayushk.jobstream.runtime;

import redis.clients.jedis.RedisClient;

@FunctionalInterface
public interface RedisConnectivityCheck {
    void check(RedisClient client);

    static RedisConnectivityCheck ping() {
        return client -> {
            if (!"PONG".equals(client.ping())) {
                throw new IllegalStateException("Redis connectivity check returned an unexpected response");
            }
        };
    }
}
