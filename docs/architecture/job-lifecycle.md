# Job Lifecycle

This document describes the persisted lifecycle used by the production `jobstream worker run` path. It adds no lifecycle states. Worker instances constructed without a claim store retain a legacy in-memory retry path; that compatibility path is not used by the production Worker composition.

## Lifecycle states

| State | Meaning |
|---|---|
| `PENDING` | New or delayed Job waiting for submission/release. |
| `QUEUED` | Persisted JobId is available in a named priority queue. |
| `PROCESSING` | A Worker owns a fenced claim and may execute the Job while its lease remains valid. |
| `COMPLETED` | The executor succeeded and the claim-validated outcome was persisted. |
| `FAILED` | Failure state used while evaluating retry policy and by the legacy Worker path; the production claim path commits retry or terminal failure atomically instead of persisting an intermediate FAILED record. |
| `RETRYING` | Retry disposition committed with a due time and destination in durable scheduler indexes. |
| `DEAD` | Terminal failure was committed to the authoritative Job record and DLQ. |

## Persisted transition ownership

| Transition | Owner | Behavior |
|---|---|---|
| `PENDING -> QUEUED` | Immediate submission or `RedisSchedulerPoller` | Submission commits Job/status indexes and priority membership atomically. Delayed release reads the authoritative Job and target index, removes schedule indexes, and inserts the priority reference in one Lua operation. |
| `QUEUED -> PROCESSING` | Worker claim | Atomic claim removes queue membership, increments Job revision, updates status indexes, and records a unique fencing token with the source queue and lease. |
| `PROCESSING -> COMPLETED` | Worker | Executor success is committed only while the claim token, revision, and lease remain valid. |
| `PROCESSING -> RETRYING` | Worker retry disposition | If policy allows a retry, one fenced Redis operation persists retry metadata, due time, revision/status indexes, and the claim-derived destination in scheduler indexes. |
| `RETRYING -> QUEUED` | `RedisSchedulerPoller` | A due retry is released to the recorded destination's priority queue; priority comes from the authoritative Job. |
| `PROCESSING -> DEAD` | Worker terminal disposition | One fenced operation persists terminal failure, updates status indexes, and adds the JobId to the DLQ. |
| `PROCESSING -> QUEUED` | Scheduler claim recovery | After lease expiry, a bounded atomic recovery validates and invalidates the old token, then restores the Job to its recorded source queue with authoritative priority. |
| `DEAD -> QUEUED` | DLQ manual requeue | The DLQ operation atomically removes its reference, resets retry count, persists the queued revision/status, registers the destination, and inserts the priority reference. |

Job creation with a delayed due time remains `PENDING`; scheduling is an index update, not a new status. `RedisJobScheduler` supports `PENDING` and `RETRYING`, stores JobIds and destination names, and preserves the full `Instant` on the authoritative Job while the ZSET score uses epoch milliseconds.

## Retry and recovery semantics

`maxRetries` is the retry allowance after the initial attempt. The production Worker calculates policy/backoff in Java, but Redis commits a retry and its durable scheduler indexes together under the claim token. A Worker or Scheduler restart therefore does not lose a retry that committed. A process crash before that script commits leaves the claim to expire and be recovered; a crash after commit leaves a durable `RETRYING` record for Scheduler release.

Lease expiry provides at-least-once recovery, not exactly-once external effects. A Job executor can repeat an external side effect after an ambiguous crash even though a stale token cannot commit JobStream state. Executors must use idempotency where repeated effects are unsafe.

## Invariants and limits

- The persisted Job is authoritative. Queue, DLQ, claim, and scheduler indexes store references/metadata, not serialized Job payloads.
- Claim source queue identity is stored with the fencing token; it is not a Job field.
- Only a valid unexpired claim can renew or commit an execution outcome.
- Scheduler recovery is bounded and per-Job atomic. If all Scheduler processes are unavailable, expired claims remain durable but wait for Scheduler restart.
- A malformed or invalid-destination scheduled record is retained for operator repair. Missing Jobs and jobs no longer in a schedulable state are cleaned deliberately.
- Process-local metrics may undercount if a process exits after a durable operation commits but before the counter increment.

The legacy Worker constructor without `JobClaimStore` persists `FAILED` and uses a process-local timer. That compatibility path is not crash-durable; production `WorkerProcessComposition` supplies the Redis claim store and durable disposition path.

## Acquisition and shutdown

Production acquisition uses nonblocking atomic claims and waits briefly when idle so shutdown is not trapped in a blocking Redis dequeue. Shutdown stops new claims, drains against one global deadline, then requests cooperative interruption. Arbitrary executor code cannot be forcibly terminated; unfinished claims are left to expire and be recovered by Scheduler.
