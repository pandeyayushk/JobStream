package io.github.pandeyayushk.jobstream.queue;

import io.github.pandeyayushk.jobstream.job.Job;

import java.time.Instant;

/** Persistence boundary for atomically creating a new delayed Job and its scheduler references. */
@FunctionalInterface
public interface DelayedJobSubmissionStore {
    Job submitDelayed(Job pendingJob, Instant executeAt, String targetQueue);
}
