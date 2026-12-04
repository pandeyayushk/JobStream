package io.github.pandeyayushk.jobstream.schedule;

import io.github.pandeyayushk.jobstream.config.SchedulerRuntimeConfig;
import redis.clients.jedis.exceptions.JedisException;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Level;
import java.util.logging.Logger;

/** Runs one serial polling loop and owns the scheduler process composition. */
public final class SchedulerRuntime implements AutoCloseable {
    private static final Logger LOGGER = Logger.getLogger(SchedulerRuntime.class.getName());
    private static final Duration MIN_SHUTDOWN_WAIT = Duration.ofSeconds(5);
    private static final Duration MAX_SHUTDOWN_WAIT = Duration.ofMinutes(5);

    private final AutoCloseable composition;
    private final SchedulerPoller poller;
    private final SchedulerRuntimeConfig config;
    private final Duration shutdownWait;
    private final SchedulerWaiter waiter;
    private final SchedulerBackoff backoff;
    private final AtomicBoolean stopRequested = new AtomicBoolean();
    private final AtomicBoolean resourceClosed = new AtomicBoolean();
    private final CountDownLatch terminated = new CountDownLatch(1);
    private final Object lifecycleLock = new Object();
    private Thread thread;
    private boolean started;
    private volatile Throwable terminationFailure;

    public SchedulerRuntime(AutoCloseable composition, SchedulerPoller poller,
                            SchedulerRuntimeConfig config, Duration shutdownWait) {
        this(composition, poller, config, shutdownWait, new MonitorSchedulerWaiter(),
                () -> ThreadLocalRandom.current().nextDouble());
    }

    SchedulerRuntime(AutoCloseable composition, SchedulerPoller poller,
                     SchedulerRuntimeConfig config, Duration shutdownWait,
                     SchedulerWaiter waiter, java.util.function.DoubleSupplier jitter) {
        this.composition = Objects.requireNonNull(composition, "Scheduler composition cannot be null");
        this.poller = Objects.requireNonNull(poller, "Scheduler poller cannot be null");
        this.config = Objects.requireNonNull(config, "Scheduler config cannot be null");
        this.shutdownWait = Objects.requireNonNull(shutdownWait, "Shutdown wait cannot be null");
        if (shutdownWait.isNegative() || shutdownWait.isZero()) {
            throw new IllegalArgumentException("Shutdown wait must be positive");
        }
        this.waiter = Objects.requireNonNull(waiter, "Scheduler waiter cannot be null");
        this.backoff = new SchedulerBackoff(config.pollInterval(), jitter);
    }

    /** Starts the scheduler thread once; Redis connectivity and component construction happen before this call. */
    public void start() {
        synchronized (lifecycleLock) {
            if (started || stopRequested.get()) {
                throw new IllegalStateException("Scheduler runtime cannot be started in its current state");
            }
            started = true;
            thread = new Thread(this::runLoop, "jobstream-scheduler");
            thread.setDaemon(true);
            thread.setUncaughtExceptionHandler((failedThread, failure) ->
                    LOGGER.log(Level.SEVERE, "Scheduler runtime terminated unexpectedly ({0})",
                            failure.getClass().getSimpleName()));
            try {
                thread.start();
            } catch (RuntimeException | Error startupFailure) {
                started = false;
                thread = null;
                closeCompositionAfterFailure(startupFailure);
                throw startupFailure;
            }
        }
    }

    /** Requests stop and wakes only the inter-poll wait; an in-flight Redis poll is left uninterrupted. */
    public void requestStop() {
        stopRequested.set(true);
        waiter.signalStop();
        synchronized (lifecycleLock) {
            if (!started) closeCompositionOnce();
        }
    }

    public void awaitTermination() {
        synchronized (lifecycleLock) {
            if (!started) throw new IllegalStateException("Scheduler runtime has not been started");
        }
        try {
            terminated.await();
        } catch (InterruptedException e) {
            requestStop();
            Thread.currentThread().interrupt();
            throw new SchedulerRuntimeException("Interrupted while waiting for scheduler shutdown", e);
        }
        rethrowTerminationFailure();
    }

    /** Returns whether the polling loop and owned composition cleanup have completed. */
    public boolean isTerminated() {
        return terminated.getCount() == 0;
    }

    public boolean isStopRequested() {
        return stopRequested.get();
    }

    /** Indicates whether the loop ended because of an unrecoverable runtime failure. */
    public boolean failed() {
        return terminationFailure != null;
    }

    @Override
    public void close() {
        requestStop();
        Thread running;
        synchronized (lifecycleLock) {
            running = thread;
        }
        if (running == null) return;
        try {
            long waitMillis = Math.max(1, shutdownWait.toMillis());
            running.join(waitMillis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new SchedulerRuntimeException("Interrupted while stopping scheduler runtime", e);
        }
        if (running.isAlive()) {
            throw new SchedulerRuntimeException(
                    "Scheduler poll did not finish within the bounded shutdown wait; Redis remains open");
        }
        rethrowTerminationFailure();
    }

    public static Duration shutdownWaitFor(SchedulerRuntimeConfig scheduler, Duration connectTimeout,
                                           Duration commandTimeout) {
        long perCallMillis = Math.max(1, connectTimeout.toMillis() + commandTimeout.toMillis());
        long calls = Math.max(1L, Math.min((long) scheduler.batchSize() * 4L, 100_000L));
        long estimated;
        try {
            estimated = Math.multiplyExact(perCallMillis, calls);
        } catch (ArithmeticException overflow) {
            estimated = Long.MAX_VALUE;
        }
        long bounded = Math.min(MAX_SHUTDOWN_WAIT.toMillis(), Math.max(MIN_SHUTDOWN_WAIT.toMillis(), estimated));
        return Duration.ofMillis(bounded);
    }

    private void runLoop() {
        int consecutiveFailures = 0;
        try {
            while (!stopRequested.get()) {
                Duration delay;
                try {
                    poller.pollOnce(config.batchSize());
                    if (!stopRequested.get()) poller.recoverExpiredClaims(config.batchSize());
                    consecutiveFailures = 0;
                    delay = config.pollInterval();
                } catch (RuntimeException failure) {
                    if (!containsRedisFailure(failure)) {
                        LOGGER.log(Level.SEVERE, "Scheduler stopped after an unrecoverable poll error ({0})",
                                failure.getClass().getSimpleName());
                        terminationFailure = failure;
                        break;
                    }
                    consecutiveFailures = Math.min(Integer.MAX_VALUE, consecutiveFailures + 1);
                    LOGGER.log(Level.WARNING, "Scheduler poll failed; retrying after bounded backoff ({0})",
                            failure.getClass().getSimpleName());
                    delay = backoff.delayForFailure(consecutiveFailures);
                }
                if (stopRequested.get()) break;
                try {
                    if (!waiter.await(delay, stopRequested::get)) break;
                } catch (InterruptedException e) {
                    requestStop();
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        } catch (RuntimeException failure) {
            terminationFailure = failure;
            LOGGER.log(Level.SEVERE, "Scheduler runtime stopped after an internal error ({0})",
                    failure.getClass().getSimpleName());
        } catch (Error fatal) {
            terminationFailure = fatal;
            throw fatal;
        } finally {
            try {
                closeCompositionOnce();
            } catch (RuntimeException | Error cleanupFailure) {
                if (terminationFailure == null) terminationFailure = cleanupFailure;
                else terminationFailure.addSuppressed(cleanupFailure);
            }
            terminated.countDown();
        }
    }

    private void closeCompositionAfterFailure(Throwable startupFailure) {
        try {
            closeCompositionOnce();
        } catch (RuntimeException | Error cleanupFailure) {
            startupFailure.addSuppressed(cleanupFailure);
        }
        terminated.countDown();
    }

    private void closeCompositionOnce() {
        if (!resourceClosed.compareAndSet(false, true)) return;
        try {
            composition.close();
        } catch (RuntimeException | Error e) {
            throw e;
        } catch (Exception e) {
            throw new SchedulerRuntimeException("Failed to close scheduler composition", e);
        }
    }

    private void rethrowTerminationFailure() {
        Throwable failure = terminationFailure;
        if (failure != null) {
            throw new SchedulerRuntimeException("Scheduler runtime terminated after an unrecoverable error", failure);
        }
    }

    private static boolean containsRedisFailure(Throwable failure) {
        for (Throwable current = failure; current != null; current = current.getCause()) {
            if (current instanceof JedisException) return true;
        }
        return false;
    }
}
