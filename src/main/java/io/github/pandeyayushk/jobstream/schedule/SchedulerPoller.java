package io.github.pandeyayushk.jobstream.schedule;

/** Moves due scheduled jobs into their ready queues without executing them. */
public interface SchedulerPoller {

    SchedulerPollResult pollOnce(int batchSize);

    /** Recover at most limit expired Worker claims; older/custom pollers may have no claim protocol. */
    default int recoverExpiredClaims(int limit) {
        return 0;
    }
}
