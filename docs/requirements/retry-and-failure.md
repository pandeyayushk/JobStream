# Retry and Failure Handling Requirements

This document records the original Phase 6 retry policy and DLQ model and the production claim-aware behavior added in Phase 10. Phase 6's local timer remains only for the legacy Worker construction path; `worker run` uses durable retry disposition.

## 1. Job retry state and semantics

`Job` stores `retryCount`, `maxRetries`, `lastErrorReason`, and `lastFailedAt`. `maxRetries` means the number of retries allowed after the initial execution. For example, `maxRetries=2` allows an initial attempt plus retry 1 and retry 2 (three executions maximum). `Job` requires `maxRetries > 0`, `retryCount >= 0`, and `retryCount <= maxRetries`.

`withRetryAttempt(reason)` accepts only a `FAILED` Job, rejects blank/null reasons and exhausted retry allowance, increments the count, records the failure reason/time, and returns a `RETRYING` Job. `resetRetryForRequeue()` accepts only `DEAD`, returns `QUEUED` with retry count reset to zero, and retains failure diagnostics.

## 2. RetryPolicy

The interface exposes `shouldRetry(Job job, Throwable cause)` and `computeBackoff(Job job)`.

- `NoRetryPolicy.shouldRetry` is always false and its backoff is zero.
- `FixedDelayRetryPolicy` returns its configured non-negative delay and permits retry while `retryCount < maxRetries`.
- `ExponentialBackoffRetryPolicy` uses the same retry-count rule. It calculates `capped = min(baseBackoffMillis * 2^retryCount, maxBackoffMillis)`, then multiplies that cap by a random value in `[0.5, 1.5)` and rounds to the nearest millisecond. Jitter is applied after the cap, so the resulting delay can exceed `maxBackoff` (up to approximately 1.5 times the cap); the configured maximum caps the pre-jitter delay only. The implementation computes using millisecond precision.

Both built-in retry-capable policies require non-null Job/cause arguments for `shouldRetry`, and non-null Job for `computeBackoff`. Exponential policy requires positive base and maximum durations with base no greater than maximum.

## 3. Worker failure and retry flow

The production claim-aware Worker evaluates the retry policy after execution failure. If retry is allowed and the retry limit is not exhausted, it builds a RETRYING snapshot with updated retry diagnostics and due time, then submits a single token-validated Redis disposition. That operation derives the destination queue from the verified claim record and atomically persists RETRYING, increments revision/status indexes, and writes the existing scheduler ZSET and target Hash. It does not commit an intermediate FAILED snapshot.

```text
PROCESSING -> FAILED -> RETRYING -> QUEUED -> PROCESSING
```

The execution task does not wait for the delay; another ready Job can use the processing capacity. The Scheduler later releases the due Job through its atomic priority-queue release operation. A committed retry survives Worker and Scheduler restarts. If the disposition does not commit, the claim remains subject to lease expiry and bounded Scheduler recovery.

If policy declines retry, attempts are exhausted, or retry policy/backoff evaluation fails, Worker submits a token-validated terminal disposition that atomically persists DEAD, updates status indexes, and adds the JobId to the DLQ:

```text
PROCESSING -> FAILED -> DEAD -> DLQ
```

The older non-claim Worker path still uses its in-memory retry executor; its timers are lost on process restart. Production `WorkerProcessComposition` supplies `RedisJobClaimStore` and uses durable disposition.

## 4. DeadLetterQueue

`DeadLetterQueue` defines `moveToDeadLetter(Job, reason)`, `listDeadJobs(offset, limit)`, `requeue(JobId, targetQueue)`, `purge()`, and `size()`. `RedisDeadLetterQueue` stores Job IDs in `jobstream:queue:dead-letter`; full `DEAD` Job records remain in the authoritative `jobstream:job:<id>` record, and the status index is updated.

`listDeadJobs` reads a list page and loads corresponding records; missing records are skipped. `purge` removes the DLQ list key; it does not delete persisted dead Job records. `size` returns the list length. Manual `requeue` returns empty when the Job does not exist or is not `DEAD`. Otherwise a Lua script checks the current revision and atomically removes the ID from the DLQ, persists the queued Job with an incremented revision, updates status indexes, and inserts the ID into the requested priority queue.

## 5. Worker acquisition and shutdown

The production Worker acquisition loop uses nonblocking atomic claims and waits 50 ms when the queue is empty. This allows shutdown to stop acquisition without waiting for a Redis blocking dequeue. The idle acquisition wait is separate from retry backoff; durable retry delays do not block processing threads.

## 6. Phase boundaries

- **Phase 6:** introduced retry policies/state, the legacy in-memory retry mechanism, failure handling, DLQ, and manual DLQ requeue.
- **Phase 8:** introduced numeric priority queues, durable delayed scheduling using Redis Sorted Sets (ZSET), revision-safe Job updates, and atomic scheduler release.
- **Phase 10 Steps 3–5:** production Worker retry is committed atomically to the existing durable scheduler indexes under fenced claim ownership; Scheduler owns due release and expired-claim recovery.

## 7. Verified Phase 6 coverage

Tests cover policy decisions, fixed delays, exponential progression and jitter bounds, Job retry state and validation, serialization/persistence round trips, Redis DLQ storage/listing/purge/requeue, retry exhaustion, manual requeue, missing DLQ jobs, failure diagnostics, and processing another ready job while a retry is scheduled. See tests under `src/test/java/io/github/pandeyayushk/jobstream/{job,retry,persistence}`. The test suite uses real Redis for Redis integration tests.
