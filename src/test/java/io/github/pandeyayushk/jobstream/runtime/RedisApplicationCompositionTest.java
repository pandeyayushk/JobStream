package io.github.pandeyayushk.jobstream.runtime;

import io.github.pandeyayushk.jobstream.config.RedisConfig;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.RedisClient;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class RedisApplicationCompositionTest {
    @Test
    void checksConnectivityBeforeExposingClientAndClosesExactlyOnce() {
        RedisClient client = RedisClient.create("localhost", 6379);
        AtomicInteger closes = new AtomicInteger();
        AtomicReference<RedisClient> checked = new AtomicReference<>();

        RedisApplicationComposition composition = RedisApplicationComposition.open(
                new RedisConfig("localhost", 6379),
                config -> client,
                checked::set,
                redis -> {
                    closes.incrementAndGet();
                    redis.close();
                }
        );

        assertSame(client, checked.get());
        assertSame(client, composition.client());
        composition.close();
        composition.close();
        assertEquals(1, closes.get());
        assertThrows(IllegalStateException.class, composition::client);
    }

    @Test
    void connectivityFailureClosesCreatedClientAndPreservesCleanupFailureAsSuppressed() {
        RedisClient client = RedisClient.create("localhost", 6379);
        AtomicInteger closes = new AtomicInteger();
        IllegalStateException startupFailure = new IllegalStateException("probe failed");
        IllegalStateException cleanupFailure = new IllegalStateException("close failed");

        IllegalStateException thrown = assertThrows(IllegalStateException.class,
                () -> RedisApplicationComposition.open(
                        new RedisConfig("localhost", 6379),
                        config -> client,
                        redis -> { throw startupFailure; },
                        redis -> {
                            closes.incrementAndGet();
                            redis.close();
                            throw cleanupFailure;
                        }));

        assertSame(startupFailure, thrown);
        assertEquals(1, closes.get());
        assertArrayEquals(new Throwable[]{cleanupFailure}, thrown.getSuppressed());
    }

    @Test
    void factoryFailureDoesNotAttemptToCloseAResourceThatWasNotCreated() {
        AtomicInteger closes = new AtomicInteger();
        IllegalStateException factoryFailure = new IllegalStateException("create failed");

        IllegalStateException thrown = assertThrows(IllegalStateException.class,
                () -> RedisApplicationComposition.open(
                        new RedisConfig("localhost", 6379),
                        config -> { throw factoryFailure; },
                        redis -> fail("connectivity check must not run"),
                        redis -> closes.incrementAndGet()));

        assertSame(factoryFailure, thrown);
        assertEquals(0, closes.get());
    }
}
