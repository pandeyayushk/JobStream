# ADR-016: Fenced Worker Claims and Durable Retry Disposition

- **Status:** Proposed for Phase 10; pending Redis schema and implementation review
- **Date:** 2026-11-29
- **Deciders:** JobStream maintainers

## Context

The current Worker removes a JobId from the priority queue before saving `PROCESSING`. The Job record has no execution lease or attempt fencing token. A process crash can therefore lose a queue reference or leave a Job in `PROCESSING` indefinitely. Retry handling persists `FAILED`, then `RETRYING`, then registers an in-memory timer as separate operations. Persisting `RETRYING` before calling `RedisJobScheduler` would still leave a crash window.

## Decision

Before production Worker rollout, add a Redis-atomic claim protocol that coordinates removal from the ready queue, `QUEUED -> PROCESSING`, and registration of an expiring claim with a unique attempt token. Lease renewal and outcome writes must verify the current token/revision. A bounded recovery process may reclaim expired attempts. The key layout and migration rules require a focused schema review before implementation.

After policy evaluation, use one Redis Lua disposition operation for a claimed attempt:

- Retry branch atomically records failure diagnostics/count, persists `RETRYING` and `scheduledAt`, updates revision/status indexes, and upserts the JobId and destination in the existing scheduler ZSET/Hash.
- Terminal branch atomically records failure diagnostics and `DEAD`, updates indexes, and appends the JobId to the existing DLQ List.

The operation validates all key types and current revision/token before mutation. It replaces the current save-FAILED/save-RETRYING/schedule-or-DLQ chain. Retry backoff is computed in Java from the selected `RetryPolicy`, but the resulting due time and disposition commit together. Scheduler poller continues to release scheduled Jobs through its existing atomic per-Job operation.

The delivery guarantee is at-least-once after lease expiry, not exactly-once. Executor side effects outside Redis may be repeated after a crash. Stale attempts cannot commit Redis outcomes after fencing changes, but fencing cannot roll back an external side effect; executor integrations must be idempotent where repetition is unsafe.

## Alternatives considered

- **Save `RETRYING`, then call `schedule`:** rejected; a crash between writes strands an unscheduled Job.
- **Use only the existing Worker-local timer:** rejected; timers vanish on process restart.
- **Requeue immediately after a crash without a lease/token:** rejected; a slow original attempt may still be running and race its replacement.
- **Claim exactly-once external execution:** rejected as unattainable for arbitrary executor side effects without transactional cooperation from those systems.

## Consequences

- Claim, lease, reaper, and disposition scripts add Redis write-path complexity and must be preflighted for key types and tested under ambiguous network outcomes.
- Lease timing and clock behavior become operational parameters.
- Job execution can repeat after lease expiry; external handlers need idempotency discipline.
- Retry and terminal failure state become restart-recoverable after the atomic operation commits.
- Metrics remain best-effort and may undercount if the process exits after Redis commit but before the local increment.

## Open questions

- Per-Job claim key versus a dedicated expiring-claim index.
- Lease duration, renew interval, and recovery batch limit.
- Whether claim fencing token belongs in the Job record, a separate Redis key, or both.
- How to handle Redis failover/clock changes while a lease is active.
- Whether retry-policy identity/version must be persisted to keep backoff stable during rolling deployments.

## Implementation notes

The exact key schema, command ordering, data cleanup, and legacy queued/PROCESSING recovery policy must be decided in an implementation ADR or amendment before scripts are written. This proposal does not change Redis schema in Step 0.
