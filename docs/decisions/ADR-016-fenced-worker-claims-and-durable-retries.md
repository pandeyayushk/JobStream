# ADR-016: Fenced Worker Claims and Durable Retry Disposition

- **Status:** Proposed for Phase 10; pending Redis schema and implementation review
- **Date:** 2026-11-29
- **Deciders:** JobStream maintainers

## Context

The current Worker removes a JobId from the priority queue before saving `PROCESSING`. The Job record has no execution lease or attempt fencing token. A process crash can therefore lose a queue reference or leave a Job in `PROCESSING` indefinitely. Retry handling persists `FAILED`, then `RETRYING`, then registers an in-memory timer as separate operations. Persisting `RETRYING` before calling `RedisJobScheduler` would still leave a crash window.

## Decision

Before production Worker rollout, add a Redis-atomic claim protocol that coordinates removal from the ready queue, `QUEUED -> PROCESSING`, and registration of a claim record containing the source queue name, expiry, and unique attempt/fencing token. The source queue is bound to that token in the claim record; do not add queue identity to the Job domain model. Lease renewal and every outcome disposition must verify that the claim record still exists and its token matches the caller's token and expected Job revision. A stale or expired token cannot renew or commit an outcome.

Retry disposition reads the destination queue from the verified claim record in the same Redis operation; it must not trust a queue name supplied independently by Worker memory. The priority is read from the authoritative Job record when inserting the retry reference. The script preserves that priority and atomically writes retry fields/status/revision plus the due-time ZSET and destination Hash. Terminal DLQ disposition also validates and consumes the same claim ownership.

Assign expired-claim recovery to the scheduler runtime, alongside due delayed-job polling. Recovery processes a bounded batch per iteration and uses a shared cursor or equivalent bounded candidate progression so malformed entries cannot starve later claims. For each candidate, a Lua operation obtains/uses Redis server `TIME` where practical, rechecks that the claim is still expired and its token still matches the authoritative claim and Job, invalidates the old fencing token, and atomically changes the Job/indexes and restores its JobId to the recorded source priority queue using priority from the authoritative Job record. Multiple scheduler instances may select the same candidate, but per-claim revalidation and token invalidation ensure at most one recovery wins. The claim record is removed or marked recovered only in that successful script. If all schedulers are unavailable, expired claims remain durable but unrecovered; Workers must not race the scheduler by reclaiming them. Work waits until a scheduler resumes.

The exact Redis key layout and migration procedure require a focused schema review before implementation. Do not mix destructive-dequeue Workers with claim-aware Workers. Stop all old Workers before enabling the claim protocol and reconcile existing data first:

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

## Open questions

- Claim-record key layout/indexing and atomic legacy reconciliation strategy.
- Lease duration, renew interval, recovery batch limit, and scheduler recovery cursor representation.
- Whether the fencing token belongs only in the claim record or is also copied into the Job record for diagnosis; the claim record remains authoritative for ownership.
- How to handle Redis failover/clock changes while a lease is active; use Redis `TIME` for lease comparisons where practical.
- Whether retry-policy identity/version must be persisted to keep backoff stable during rolling deployments.

## Implementation notes

The exact key schema, command ordering, data cleanup, and legacy queued/PROCESSING recovery policy must be decided in an implementation ADR or amendment before scripts are written. This proposal does not change Redis schema in Step 0.
