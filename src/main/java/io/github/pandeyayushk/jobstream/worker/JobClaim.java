package io.github.pandeyayushk.jobstream.worker;

import io.github.pandeyayushk.jobstream.job.Job;

import java.time.Instant;
import java.util.Objects;

/** A durable, fenced ownership record for one execution attempt. */
public record JobClaim(Job job, String sourceQueue, String workerId, String token,
                       long attempt, Instant leaseExpiresAt) {
    public JobClaim {
        Objects.requireNonNull(job, "Job cannot be null");
        Objects.requireNonNull(sourceQueue, "Source queue cannot be null");
        Objects.requireNonNull(workerId, "Worker id cannot be null");
        Objects.requireNonNull(token, "Fencing token cannot be null");
        Objects.requireNonNull(leaseExpiresAt, "Lease expiry cannot be null");
    }
}
