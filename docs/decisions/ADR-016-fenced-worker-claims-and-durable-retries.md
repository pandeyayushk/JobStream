# ADR-016: Fenced Worker Claims and Durable Retry Disposition

- **Status:** Accepted; implemented and integration-tested in Phase 10 Step 3
- **Date:** 2026-11-29
- **Deciders:** JobStream maintainers

## Context

The current Worker removes a JobId from the priority queue before saving `PROCESSING`. The Job record has no execution lease or attempt fencing token. A process crash can therefore lose a queue reference or leave a Job in `PROCESSING` indefinitely. Retry handling persists `FAILED`, then `RETRYING`, then registers an in-memory timer as separate operations. Persisting `RETRYING` before calling `RedisJobScheduler` would still leave a crash window.

## Decision

Before production Worker rollout, add a Redis-atomic claim protocol that coordinates removal from the ready queue, `QUEUED -> PROCESSING`, and registration of a claim record containing the source queue name, expiry, and unique attempt/fencing token. The source queue is bound to that token in the claim record; do not add queue identity to the Job domain model. Lease renewal and every outcome disposition must verify that the claim record still exists and its token matches the caller's token and expected Job revision. A stale or expired token cannot renew or commit an outcome.

Retry disposition reads the destination queue from the verified claim record in the same Redis operation; it must not trust a queue name supplied independently by Worker memory. The priority is read from the authoritative Job record when inserting the retry reference. The script preserves that priority and atomically writes retry fields/status/revision plus the due-time ZSET and destination Hash. Terminal DLQ disposition also validates and consumes the same claim ownership.

Assign expired-claim recovery to the scheduler runtime, alongside due delayed-job polling. Recovery processes a bounded batch per iteration and uses a shared cursor or equivalent bounded candidate progression so malformed entries cannot starve later claims. For each candidate, a Lua operation obtains/uses Redis server `TIME` where practical, rechecks that the claim is still expired and its token still matches the authoritative claim and Job, invalidates the old fencing token, and atomically changes the Job/indexes and restores its JobId to the recorded source priority queue using priority from the authoritative Job record. Multiple scheduler instances may select the same candidate, but per-claim revalidation and token invalidation ensure at most one recovery wins. The claim record is removed or marked recovered only in that successful script. If all schedulers are unavailable, expired claims remain durable but unrecovered; Workers must not race the scheduler by reclaiming them. Work waits until a scheduler resumes.

The Step 3 implementation uses this Redis key layout:

- `jobstream:claims:leases`: sorted set of JobIds scored by lease expiry in epoch milliseconds.
- `jobstream:claim:<jobId>`: hash containing token, source queue, Worker ID, attempt, persisted revision and lease expiry. It contains no payload, has no TTL, and is removed only by successful disposition or recovery.
- `jobstream:claims:recovery-cursor`: persistent Redis `ZSCAN` cursor for rotating through the lease index; it has no TTL. Each scheduler pass scans one cursor page (using the requested batch as Redis's `COUNT` hint) and selects at most that many expired claims. A page can contain fewer due claims, so later passes continue from the stored cursor; the cursor wraps to zero when the scan completes.

The authoritative Job remains in `jobstream:job:<jobId>`. Claiming atomically removes the current priority queue member and membership reference, writes PROCESSING with the next revision, updates status indexes, writes the claim hash, and adds the lease index entry. Claim creation and every outcome compare the exact expected serialized Job snapshot; scripts do not convert revisions to Lua numbers. Lease creation, renewal, and expiry checks use Redis `TIME`.

Completion, retry disposition, terminal DLQ disposition, and recovery validate the current token and Job snapshot in Redis. Retry reads the destination from the claim hash and atomically writes RETRYING, scheduledAt, revision/status indexes, and the existing scheduler ZSET/Hash. Terminal disposition atomically writes DEAD, updates indexes, adds the JobId to the existing DLQ List, and removes claim indexes. Recovery is bounded by the batch limit; each selected candidate is revalidated and, if expired, atomically changes PROCESSING to QUEUED, invalidates the token, and restores the JobId to its recorded source priority queue with priority from the authoritative Job. Multiple schedulers can select the same candidate, but only one script can consume its token.

Do not mix destructive-dequeue Workers with claim-aware Workers. Stop all old Workers before enabling the claim protocol and reconcile existing data first:

- `PROCESSING` Jobs without claim records are ambiguous: prior external work may still be running or may have completed. Preserve them for explicit operator disposition; do not automatically retry.
- `QUEUED` Jobs with no queue membership can be reinserted only if their source queue is established from an unambiguous durable reference. Do not infer a queue from configuration or Job fields.
- Existing Job records do not store queue identity. Resolve it only from an existing queue membership, scheduler target, or verified claim record. If none identifies exactly one queue, require operator intervention.
- Contradictory, duplicate, malformed, or otherwise ambiguous references remain untouched and are reported for manual repair. The reconciliation procedure is bounded, repeatable, dry-runnable, and never promises recovery when the original queue cannot be established.

After policy evaluation, use one Redis Lua disposition operation for a claimed attempt. It validates claim ownership and derives the retry destination queue from the claim record:

- Retry branch atomically records failure diagnostics/count, persists `RETRYING` and `scheduledAt`, updates revision/status indexes, and upserts the JobId and claim-record destination in the existing scheduler ZSET/Hash. Queue identity is not added to Job; priority is preserved from the authoritative Job record.
- Terminal branch atomically records failure diagnostics and `DEAD`, updates indexes, and appends the JobId to the existing DLQ List.

The operation validates all key types and current revision/token before mutation. It replaces the current save-FAILED/save-RETRYING/schedule-or-DLQ chain. Retry backoff is computed in Java from the selected `RetryPolicy`, but the resulting due time and disposition commit together. Scheduler poller continues to release scheduled Jobs through its existing atomic per-Job operation.

The delivery guarantee is at-least-once after lease expiry, not exactly-once. Executor side effects outside Redis may be repeated after a crash. Stale attempts cannot commit Redis outcomes after fencing changes, but fencing cannot roll back an external side effect; executor integrations must be idempotent where repetition is unsafe.

## Alternatives considered

- **Save `RETRYING`, then call `schedule`:** rejected; a crash between writes strands an unscheduled Job.
- **Use only the existing Worker-local timer:** rejected; timers vanish on process restart.
- **Requeue immediately after a crash without a lease/token:** rejected; a slow original attempt may still be running and race its replacement.
- **Claim exactly-once external execution:** rejected as unattainable for arbitrary executor side effects without transactional cooperation from those systems.

## Consequences

- Claim, lease, recovery, and disposition scripts add Redis write-path complexity and must be preflighted for key types and tested under ambiguous network outcomes.
- Lease timing and clock behavior become operational parameters.
- Job execution can repeat after lease expiry; external handlers need idempotency discipline.
- Retry and terminal failure state become restart-recoverable after the atomic operation commits.
- Metrics remain best-effort and may undercount if the process exits after Redis commit but before the local increment.

## Remaining operational limits

- The implementation does not provide an automated legacy reconciliation command. Ambiguous legacy records require operator disposition as described above.
- Phase 10 Step 5 now supplies the production `jobstream worker run` command and Worker composition. It does not supply application-specific executor implementations; applications must provide `JobExecutorProvider` services.
- Retry-policy identity/version is not persisted; retry delay is selected using the active Worker policy before atomic disposition.
- Redis failover and clock changes remain operational risks; server time is used for lease decisions, while Redis durability and failover semantics are deployment concerns.

## Implementation notes

The source queue is claim metadata rather than a Job field. Do not claim exactly-once execution: a process crash can repeat external side effects after lease expiry even though stale attempts cannot commit Redis state.
