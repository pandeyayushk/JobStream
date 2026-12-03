package io.github.pandeyayushk.jobstream.schedule;

/** Safe lifecycle failure for scheduler startup, polling, or shutdown. */
public final class SchedulerRuntimeException extends RuntimeException {
    public SchedulerRuntimeException(String message) {
        super(message);
    }

    public SchedulerRuntimeException(String message, Throwable cause) {
        super(message, cause);
    }
}
