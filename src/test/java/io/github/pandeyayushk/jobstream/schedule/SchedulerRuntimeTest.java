package io.github.pandeyayushk.jobstream.schedule;

import io.github.pandeyayushk.jobstream.config.SchedulerRuntimeConfig;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.exceptions.JedisConnectionException;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class SchedulerRuntimeTest {
    @Test
    void pollsSeriallyWithConfiguredBatchAndWaitsAfterEachCompletedPoll() {
        AtomicReference<SchedulerRuntime> runtimeRef = new AtomicReference<>();
        AtomicInteger inFlight = new AtomicInteger();
        AtomicInteger maxInFlight = new AtomicInteger();
        AtomicInteger polls = new AtomicInteger();
        AtomicInteger recoveries = new AtomicInteger();
        AtomicBoolean pollThreadDaemon = new AtomicBoolean();
        List<Integer> batches = new ArrayList<>();
        RecordingWaiter waiter = new RecordingWaiter();
        SchedulerPoller poller = new SchedulerPoller() {
            @Override public SchedulerPollResult pollOnce(int batch) {
                pollThreadDaemon.set(Thread.currentThread().isDaemon());
                maxInFlight.accumulateAndGet(inFlight.incrementAndGet(), Math::max);
                batches.add(batch);
                if (polls.incrementAndGet() == 3) runtimeRef.get().requestStop();
                inFlight.decrementAndGet();
                return new SchedulerPollResult(0, 0, 0, 0);
            }
            @Override public int recoverExpiredClaims(int limit) {
                assertEquals(17, limit);
                recoveries.incrementAndGet();
                return 0;
            }
        };
        SchedulerRuntime runtime = new SchedulerRuntime(() -> { }, poller,
                new SchedulerRuntimeConfig(Duration.ofMillis(250), 17), Duration.ofSeconds(1), waiter, () -> 0.5);
        runtimeRef.set(runtime);

        runtime.start();
        runtime.awaitTermination();
        runtime.close();

        assertEquals(List.of(17, 17, 17), batches);
        assertEquals(2, recoveries.get());
        assertEquals(1, maxInFlight.get());
        assertTrue(pollThreadDaemon.get());
        assertEquals(List.of(Duration.ofMillis(250), Duration.ofMillis(250)), waiter.delays);
    }

    @Test
    void transientRedisFailuresBackOffAndSuccessfulPollResetsBackoff() {
        AtomicReference<SchedulerRuntime> runtimeRef = new AtomicReference<>();
        AtomicInteger polls = new AtomicInteger();
        RecordingWaiter waiter = new RecordingWaiter();
        SchedulerRuntime runtime = new SchedulerRuntime(() -> { }, batch -> {
            int call = polls.incrementAndGet();
            if (call == 1 || call == 2 || call == 4) {
                throw new JobSchedulingException("transient", new JedisConnectionException("offline"));
            }
            if (call == 5) runtimeRef.get().requestStop();
            return new SchedulerPollResult(0, 0, 0, 0);
        }, new SchedulerRuntimeConfig(Duration.ofMillis(100), 5), Duration.ofSeconds(1), waiter, () -> 1.0);
        runtimeRef.set(runtime);

        runtime.start();
        runtime.awaitTermination();

        assertEquals(5, polls.get());
        assertEquals(List.of(Duration.ofMillis(100), Duration.ofMillis(200),
                Duration.ofMillis(100), Duration.ofMillis(100)), waiter.delays);
    }

    @Test
    void programmingFailureStopsRuntimeWithoutRetryingAndClosesComposition() {
        AtomicInteger polls = new AtomicInteger();
        AtomicInteger closes = new AtomicInteger();
        SchedulerRuntime runtime = new SchedulerRuntime(closes::incrementAndGet, batch -> {
            polls.incrementAndGet();
            throw new IllegalStateException("invalid poll state");
        }, new SchedulerRuntimeConfig(Duration.ofMillis(1), 2), Duration.ofSeconds(1),
                new RecordingWaiter(), () -> 0.5);

        runtime.start();
        assertThrows(SchedulerRuntimeException.class, runtime::awaitTermination);
        assertEquals(1, polls.get());
        assertEquals(1, closes.get());
        assertThrows(SchedulerRuntimeException.class, runtime::close);
        assertEquals(1, closes.get());
    }

    @Test
    void closeWaitsForInFlightPollAndPreventsFurtherPolls() throws Exception {
        CountDownLatch pollEntered = new CountDownLatch(1);
        CountDownLatch finishPoll = new CountDownLatch(1);
        CountDownLatch closeStarted = new CountDownLatch(1);
        CountDownLatch closeFinished = new CountDownLatch(1);
        AtomicInteger polls = new AtomicInteger();
        AtomicInteger closes = new AtomicInteger();
        AtomicBoolean pollThreadDaemon = new AtomicBoolean();
        SchedulerRuntime runtime = new SchedulerRuntime(closes::incrementAndGet, batch -> {
            pollThreadDaemon.set(Thread.currentThread().isDaemon());
            polls.incrementAndGet();
            pollEntered.countDown();
            try {
                assertTrue(finishPoll.await(2, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
            return new SchedulerPollResult(0, 0, 0, 0);
        }, new SchedulerRuntimeConfig(Duration.ofMillis(1), 3), Duration.ofSeconds(5),
                new RecordingWaiter(), () -> 0.5);

        runtime.start();
        assertTrue(pollEntered.await(2, TimeUnit.SECONDS));
        Thread closer = new Thread(() -> {
            closeStarted.countDown();
            runtime.close();
            closeFinished.countDown();
        });
        closer.start();
        assertTrue(closeStarted.await(1, TimeUnit.SECONDS));
        assertEquals(0, closes.get());
        finishPoll.countDown();
        assertTrue(closeFinished.await(2, TimeUnit.SECONDS));
        closer.join();

        assertEquals(1, polls.get());
        assertEquals(1, closes.get());
        assertTrue(pollThreadDaemon.get());
        runtime.close();
        assertEquals(1, closes.get());
    }

    @Test
    void shutdownTimeoutLeavesBlockedPollAndRedisCompositionUntouchedUntilPollReturns() throws Exception {
        CountDownLatch pollEntered = new CountDownLatch(1);
        CountDownLatch releasePoll = new CountDownLatch(1);
        AtomicInteger polls = new AtomicInteger();
        AtomicInteger closes = new AtomicInteger();
        AtomicBoolean pollInterrupted = new AtomicBoolean();
        AtomicBoolean pollThreadDaemon = new AtomicBoolean();
        SchedulerRuntime runtime = new SchedulerRuntime(closes::incrementAndGet, batch -> {
            polls.incrementAndGet();
            pollThreadDaemon.set(Thread.currentThread().isDaemon());
            pollEntered.countDown();
            try {
                releasePoll.await();
            } catch (InterruptedException e) {
                pollInterrupted.set(true);
                Thread.currentThread().interrupt();
                throw new AssertionError("Active poll was interrupted", e);
            }
            return new SchedulerPollResult(0, 0, 0, 0);
        }, new SchedulerRuntimeConfig(Duration.ofMillis(1), 4), Duration.ofMillis(100),
                new RecordingWaiter(), () -> 0.5);

        try {
            runtime.start();
            assertTrue(pollEntered.await(2, TimeUnit.SECONDS));
            SchedulerRuntimeException timeout = assertThrows(SchedulerRuntimeException.class, runtime::close);

            assertTrue(timeout.getMessage().contains("bounded shutdown wait"));
            assertTrue(pollThreadDaemon.get());
            assertFalse(pollInterrupted.get());
            assertEquals(1, polls.get());
            assertEquals(0, closes.get());

            releasePoll.countDown();
            runtime.awaitTermination();
            assertEquals(1, closes.get());
            runtime.close();
            assertEquals(1, closes.get());
        } finally {
            releasePoll.countDown();
        }
    }

    @Test
    void interruptionOfWaitRestoresFlagAndClosesComposition() {
        AtomicBoolean closedWithInterrupt = new AtomicBoolean();
        SchedulerWaiter interruptingWaiter = new SchedulerWaiter() {
            @Override
            public boolean await(Duration duration, java.util.function.BooleanSupplier stopRequested)
                    throws InterruptedException {
                throw new InterruptedException("test");
            }

            @Override
            public void signalStop() { }
        };
        SchedulerRuntime runtime = new SchedulerRuntime(
                () -> closedWithInterrupt.set(Thread.currentThread().isInterrupted()),
                batch -> new SchedulerPollResult(0, 0, 0, 0),
                new SchedulerRuntimeConfig(Duration.ofMillis(1), 1), Duration.ofSeconds(1),
                interruptingWaiter, () -> 0.5);

        runtime.start();
        runtime.awaitTermination();
        assertTrue(closedWithInterrupt.get());
    }

    @Test
    void configuredShutdownWaitUsesTimeoutsAndIsBounded() {
        assertTrue(SchedulerRuntime.shutdownWaitFor(new SchedulerRuntimeConfig(Duration.ofMillis(1), 1),
                Duration.ofMillis(10), Duration.ofMillis(20)).compareTo(Duration.ofSeconds(5)) >= 0);
        assertEquals(Duration.ofMinutes(5), SchedulerRuntime.shutdownWaitFor(
                new SchedulerRuntimeConfig(Duration.ofMillis(1), 10_000),
                Duration.ofMinutes(5), Duration.ofMinutes(5)));
    }

    private static final class RecordingWaiter implements SchedulerWaiter {
        private final List<Duration> delays = new ArrayList<>();

        @Override
        public boolean await(Duration duration, java.util.function.BooleanSupplier stopRequested) {
            delays.add(duration);
            return !stopRequested.getAsBoolean();
        }

        @Override
        public void signalStop() { }
    }
}
