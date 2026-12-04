package io.github.pandeyayushk.jobstream.worker;

import io.github.pandeyayushk.jobstream.job.Job;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;

/** Atomic Redis claim and disposition boundary used by Workers and scheduler recovery. */
public interface JobClaimStore {
    Optional<JobClaim> claimNext(String queue, String workerId, Duration lease);
    boolean renew(JobClaim claim, Duration lease);
    void complete(JobClaim claim, Job completed);
    void retry(JobClaim claim, Job retrying, Instant dueAt);
    void deadLetter(JobClaim claim, Job dead);
    int recoverExpired(int limit);
}
