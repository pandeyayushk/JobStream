# System Overview

JobStream is a Java 21 Redis-backed job queue. Phase 8 priority and durable scheduling infrastructure and Phase 9 observability/API integration are implemented. Phase 9 provides a runnable `jobstream api` command, management routes, metrics, and startup queue-registry backfill. Worker retry integration, CLI priority/delay flags, production Worker and scheduler-poller runtimes, and deployment controls remain future work.

## Implemented subsystems

1. **Domain (`job`, `payload`)** — immutable Jobs, lifecycle states, priority, scheduled timestamp, retry data, and payload.
2. **Serialization and persistence** — Jackson serialization, authoritative Job records, status indexes, and revision-based optimistic concurrency.
3. **Queue and submission (`queue`)** — named Redis priority Sorted Sets, FIFO tie-breaking for equal priorities, Redis Set queue registry, legacy active List migration/backfill, atomic submission, and JobId-only queue operations.
4. **Scheduling (`schedule`)** — durable JobId schedule indexes, destination routing, and bounded atomic release to priority queues.
5. **Worker and execution (`worker`, `executor`)** — queue acquisition, registered execution, lifecycle, heartbeat, and bounded processing.
6. **Retry and failure (`retry`)** — retry policy, existing in-memory Worker retry delays, Redis DLQ, and manual requeue.
7. **CLI (`cli`)** — operator commands for job submission/inspection and `api`, which starts the embedded management server. CLI submission has no delay or priority flags.
8. **HTTP API (`api`)** — JDK HTTP server with bounded executor, health routes, job/queue/worker/DLQ management, and JSON metrics. Liveness is Redis-independent; readiness PING uses the configured credentials.

## Architecture flows

The persisted Job record remains authoritative. Queue and scheduler structures contain references and routing data; they do not contain competing serialized Job copies.

### Immediate submission and execution

```text
Job (PENDING)
  -> QueueCoordinator.submit
  -> revision-aware RedisJobSubmissionStore Lua script
       -> authoritative Job record (QUEUED, incremented revision)
       -> status indexes
       -> named priority queue ZSET + membership Hash
  -> Worker acquires JobId through JobQueue
  -> JobRepository loads authoritative Job
  -> Worker persists PROCESSING and executes
```

The priority queue score is negative numeric priority. A fixed-width Redis Stream ID in each member provides FIFO ordering among equal priorities. The membership Hash prevents duplicate JobId entries. The submission operation returns the persisted queued Job snapshot, including its incremented revision.

### Durable scheduling and release

```text
JobScheduler
  -> delayed Sorted Set (JobId, epoch-millisecond due score)
  -> target Hash (JobId, queue name)
  -> SchedulerPoller.pollOnce(batchSize)
  -> per-Job atomic release script
       -> authoritative Job status/revision + status indexes
       -> remove delayed ZSET and target Hash entries
       -> insert JobId in target priority queue + membership Hash
  -> Worker acquires JobId and loads the authoritative Job
```

API startup uses `CliContext` to create the authoritative Job repository, submission coordinator, queue/worker registries, DLQ, and shared process-local metrics. The same Redis configuration (including optional `JOBSTREAM_REDIS_PASSWORD`) is passed to the application client and readiness check. Legacy queue backfill runs before the HTTP listener starts. The API binds to loopback by default. Optional bearer authentication uses `JOBSTREAM_API_AUTH_TOKEN` or `JOBSTREAM_API_AUTH_TOKEN_FILE`; non-loopback binding requires both a configured token and explicit `--allow-remote`, plus a trusted authenticated TLS proxy or equivalent network controls. Liveness remains unauthenticated; readiness and management routes require a bearer token when configured. With no token, only loopback binding is permitted and existing local-development behavior remains available.

API counters are process-local. The API command does not start a Worker, so a separately deployed Worker process has its own metrics and those counters are not reflected by this API's `/metrics`. `Worker` supports explicit metrics injection for a future runtime composition.

Scheduler indexes store JobIds and queue names only. The full scheduled `Instant` and other Job fields remain in the authoritative Job record. The poller uses an injected Clock and persistent rotating cursor. Its Lua release operation coordinates Job compare-and-set, lifecycle/status-index changes, scheduler cleanup, and queue membership atomically for each Job. Polling does not execute Jobs and is not automatically started by production bootstrap code.

## Revision concurrency

New Jobs have revision zero. Legacy serialized records without a revision are read as revision zero. Job writers compare revisions atomically and reject stale snapshots. Repository save and queue submission return their persisted snapshots; scheduler and dead-letter operations also preserve newer fields by checking the current record before writing. This protects priority, scheduledAt, retry fields, payload, metadata, and status from stale overwrites.

## Retry boundary

The production Worker uses a fenced claim record. On retry, one token-validated Redis operation persists `RETRYING` and its due time/destination in the existing scheduler indexes; the Scheduler releases it later. Terminal DLQ disposition is also atomic with the Job update. A legacy Worker constructor without a claim store retains the older process-local retry timer, but production `worker run` does not use it. External executor effects remain at-least-once across ambiguous crashes.

## Phase 8 deferred integrations

1. Connecting Worker retry backoff to `RedisJobScheduler`.
2. Adding delayed and priority submission flags to the CLI.
3. Production runtime bootstrap and automatic poller lifecycle management.

See [project structure](project-structure.md), [job lifecycle](job-lifecycle.md), the [Phase 8 guide](../versions/v8-scheduling-and-priority/README.md), [ADR-010](../decisions/ADR-010-numeric-priority-queue.md), and [ADR-011](../decisions/ADR-011-durable-job-scheduling.md).
