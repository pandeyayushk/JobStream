package io.github.pandeyayushk.jobstream.schedule;

import io.github.pandeyayushk.jobstream.config.RuntimeConfig;
import io.github.pandeyayushk.jobstream.config.RedisConfig;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.RedisClient;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class SchedulerProcessCompositionTest {
    @Test
    void productionCompositionBuildsRedisSchedulerAndPollerOverPingedApplicationClient() {
        RedisClient client = RedisClient.create("localhost", 6379);
        AtomicReference<RedisClient> pingedClient = new AtomicReference<>();
        AtomicInteger factoryCalls = new AtomicInteger();
        RuntimeConfig config = RuntimeConfig.defaults(new RedisConfig("localhost", 6379));

        SchedulerProcessComposition composition = SchedulerProcessComposition.open(config,
                ignored -> {
                    factoryCalls.incrementAndGet();
                    return client;
                }, pingedClient::set);

        assertEquals(1, factoryCalls.get());
        assertSame(client, pingedClient.get());
        assertInstanceOf(RedisJobScheduler.class, composition.scheduler());
        assertInstanceOf(RedisSchedulerPoller.class, composition.poller());
        composition.close();
        composition.close();
    }

    @Test
    void constructsSchedulerServicesOverBorrowedClientAndClosesOwnerIdempotently() {
        RedisClient client = RedisClient.create("localhost", 6379);
        AtomicInteger closes = new AtomicInteger();
        SchedulerProcessComposition composition = SchedulerProcessComposition.create(
                () -> {
                    closes.incrementAndGet();
                    client.close();
                }, client, borrowed -> {
                    assertSame(client, borrowed);
                    return new SchedulerProcessComposition.Components(
                            new StubScheduler(), batch -> new SchedulerPollResult(0, 0, 0, 0));
                });

        assertNotNull(composition.scheduler());
        assertNotNull(composition.poller());
        composition.close();
        composition.close();
        assertEquals(1, closes.get());
    }

    @Test
    void componentConstructionFailureClosesOwnerAndPreservesCleanupFailure() {
        RedisClient client = RedisClient.create("localhost", 6379);
        AtomicInteger closes = new AtomicInteger();
        IllegalStateException constructionFailure = new IllegalStateException("construction failed");
        IllegalStateException cleanupFailure = new IllegalStateException("cleanup failed");

        IllegalStateException thrown = assertThrows(IllegalStateException.class,
                () -> SchedulerProcessComposition.create(() -> {
                    closes.incrementAndGet();
                    client.close();
                    throw cleanupFailure;
                }, client, ignored -> { throw constructionFailure; }));

        assertSame(constructionFailure, thrown);
        assertArrayEquals(new Throwable[]{cleanupFailure}, thrown.getSuppressed());
        assertEquals(1, closes.get());
    }

    private static final class StubScheduler implements JobScheduler {
        @Override public void schedule(io.github.pandeyayushk.jobstream.job.JobId id,
                                       java.time.Instant at, String queue) { }
        @Override public void scheduleDelayed(io.github.pandeyayushk.jobstream.job.JobId id,
                                              java.time.Duration delay, String queue) { }
        @Override public long scheduledCount() { return 0; }
    }
}
