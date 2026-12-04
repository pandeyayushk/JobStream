package io.github.pandeyayushk.jobstream.worker;

import io.github.pandeyayushk.jobstream.runtime.WorkerProcessComposition;

import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;

/** Process lifecycle for a single composed Worker. */
public final class WorkerRuntime implements AutoCloseable {
    private final WorkerProcessComposition composition;
    private final CountDownLatch stopped = new CountDownLatch(1);
    private final AtomicBoolean started = new AtomicBoolean();
    private final AtomicBoolean closing = new AtomicBoolean();

    public WorkerRuntime(WorkerProcessComposition composition) {
        this.composition = Objects.requireNonNull(composition, "Worker composition cannot be null");
    }

    public void start() {
        if (!started.compareAndSet(false, true)) throw new WorkerException("Worker runtime has already started");
        try { composition.start(); }
        catch (RuntimeException | Error failure) {
            closing.set(true);
            try { composition.close(); }
            catch (RuntimeException | Error cleanupFailure) { failure.addSuppressed(cleanupFailure); }
            stopped.countDown();
            throw failure;
        }
    }

    public void awaitTermination() {
        try { stopped.await(); }
        catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); }
    }

    @Override
    public void close() {
        if (!closing.compareAndSet(false, true)) return;
        try { composition.close(); }
        finally { stopped.countDown(); }
    }
}
