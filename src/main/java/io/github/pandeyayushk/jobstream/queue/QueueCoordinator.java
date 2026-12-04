package io.github.pandeyayushk.jobstream.queue;

import io.github.pandeyayushk.jobstream.job.Job;

import java.time.Duration;

public interface QueueCoordinator {

    Job submit(Job job, String queueName);

    /** Creates a PENDING Job and schedules its first execution atomically when supported. */
    default Job submitDelayed(Job job, String queueName, Duration delay) {
        throw new UnsupportedOperationException("Delayed submission is not supported by this coordinator");
    }
}
