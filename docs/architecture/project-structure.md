# Project Structure

This is the canonical guide to the implemented Java packages and their responsibilities. Phase 8 priority infrastructure lives in `queue`; scheduling infrastructure lives in `schedule`. There is no `priority` package.

## Repository layout

```text
src/main/java/io/github/pandeyayushk/jobstream/
  Main.java
  cli/           Picocli commands and shared CLI context
  api/           API errors, management handlers, metrics provider, embedded HTTP server and health/readiness checks
  config/        ApiConfig, RedisConfig
  executor/      JobExecutor, ExecutionResult, registry
  job/           Job, JobId, JobStatus
  payload/       Payload domain abstraction
  persistence/   JobRepository and RedisJobRepository
  queue/         JobQueue, RedisJobQueue, QueueRegistry and RedisQueueRegistry,
                 priority queue storage, submission coordinator and Redis submission store
  retry/         retry policies, DeadLetterQueue and RedisDeadLetterQueue
  schedule/      JobScheduler, RedisJobScheduler, SchedulerPoller,
                 RedisSchedulerPoller and SchedulerPollResult
  serialization/ JobSerializer and JacksonJobSerializer
  worker/        Worker lifecycle, configuration and registry

src/test/java/io/github/pandeyayushk/jobstream/
  api/ cli/ config/ executor/ job/ payload/ persistence/ queue/
  retry/ schedule/ serialization/ worker/
```

The `api` package implements the JDK HTTP server, health and management routes, and JSON metrics. The `cli` package exposes a packaged `api` subcommand and composes its services through `CliContext`. The command performs legacy queue-registry backfill before opening the listener. Phase 9 is complete; deployment/runtime work remains Phase 10.

## Package responsibilities and status

| Package | Responsibility and implemented types | Status |
|---|---|---|
| `job` | Immutable `Job`, `JobId`, `JobStatus`; priority, optional `scheduledAt`, retry metadata, and persisted revision | Implemented, Phase 1 and Phase 8 domain extension |
| `payload` | Structured execution payload | Implemented, Phase 1 |
| `serialization` | `JobSerializer`, `JacksonJobSerializer`; legacy-compatible persisted Job JSON | Implemented, Phase 2 |
| `persistence` | `JobRepository`, `RedisJobRepository`, revision-aware save and status indexes | Implemented, Phases 2 and 8 concurrency updates |
| `api` | `ApiException`, `ErrorResponse`, `ReadinessCheck`, `RedisReadinessCheck`, `JobStreamApiServer`, `ApiMetricsProvider`, management handlers | Implemented, Phase 9; runnable through `jobstream api` |
| `config` | `ApiConfig`, `RedisConfig` | Implemented API and Redis configuration |
| `queue` | `JobQueue`, `RedisJobQueue`, `RedisPriorityQueueStore`, `QueueRegistry`, `RedisQueueRegistry`, `QueueCoordinator`, `QueueCoordinatorImp`, `JobSubmissionStore`, `RedisJobSubmissionStore` | Implemented, Phases 3 and 8; queue discovery/backfill, Phase 9 |
| `worker` | Worker acquisition, execution lifecycle, registry and heartbeat | Implemented, Phases 4–5; not wired to durable retry scheduling |
| `executor` | `JobExecutor`, `ExecutionResult`, executor registry | Implemented, Phase 5 |
| `retry` | Retry policy and DLQ abstractions/implementation | Implemented, Phase 6; retry delays remain Worker-local and in-memory |
| `cli` | Picocli operator commands, shared Redis/application context, and API server command | Implemented, Phases 7 and 9; no scheduling or priority submission flags |
| `schedule` | `JobScheduler`, `RedisJobScheduler`, `SchedulerPoller`, `RedisSchedulerPoller`, `SchedulerPollResult`, `JobSchedulingException` | Infrastructure implemented, Phase 8; no runtime bootstrap |
| `config` | `RedisConfig` | Implemented; centralized application configuration remains future work |

`RedisPriorityQueueStore` owns the active priority queue's Redis key layout, ordering scripts, duplicate-membership handling, and legacy List migration. `RedisSchedulerPoller` shares that queue storage helper and owns bounded due-candidate progression and atomic release. The `Job` domain package remains independent of Redis and Jackson.

## Data ownership and dependencies

- The serialized Job at `jobstream:job:<jobId>` is authoritative. Status sets, active queues, the DLQ, and scheduler indexes contain JobId references or routing data.
- `QueueCoordinatorImp` prepares the `QUEUED` Job and delegates submission to `JobSubmissionStore`. `RedisJobSubmissionStore` atomically checks revision, persists the returned Job snapshot, updates status indexes, and inserts the JobId into its priority queue.
- `RedisJobRepository`, queue submission, scheduling, and DLQ updates use optimistic concurrency when writing Job records. Stale revisions fail rather than replacing newer Job fields.
- `RedisJobScheduler` owns durable scheduling writes. `RedisSchedulerPoller` reads authoritative Jobs and, in one release script per Job, changes status/revision, updates indexes, removes scheduling references, and inserts into the priority queue.
- Production `WorkerProcessComposition` injects `RedisJobClaimStore`; Worker claims queue references with fencing, renews leases on a bounded executor, and commits retry/DLQ outcomes atomically. Retry due times use the existing scheduler indexes. A legacy Worker construction path without a claim store retains an in-memory retry timer and is not used by `worker run`.

```text
cli -> QueueCoordinator -> JobSubmissionStore -> Redis Job + status indexes + priority queue
worker <- JobQueue <- priority queue
worker -> JobRepository -> authoritative Job

JobScheduler -> delayed ZSET + target Hash -> SchedulerPoller
                                   -> atomic release -> priority queue -> Worker
```

The `api` subcommand owns the application `CliContext` for its process. `CliContext` shares one `ProcessLocalJobMetrics` instance with the submission coordinator, Redis DLQ, and API dependencies. `WorkerProcessComposition` separately creates one process-local metrics instance and injects it into that process's Worker and DLQ. API and Worker counters are independent and are not aggregated across processes.

Before starting `JobStreamApiServer`, `CliContext` runs `RedisQueueRegistry.backfillExistingQueues()`. The scan is repeatable; a backfill failure prevents the listener from starting. The shared Redis client uses configured host/port and optional `JOBSTREAM_REDIS_PASSWORD` authentication. `RedisReadinessCheck` uses the same `RedisConfig` through a separate short-lived client.

## Runtime integration status

The Phase 8 priority and durable scheduling infrastructure is integrated by the Phase 10 Worker and Scheduler runtimes. The CLI supports priority and delayed submission. Worker retry disposition writes durable scheduler state atomically, and the Scheduler process handles due release and expired claim recovery. Production runtime startup is still explicit per process; there is no combined process mode or automatic cross-process supervisor.

The CLI API command does not start a Worker or SchedulerPoller. Those runtimes, authenticated deployment controls, and deployment packaging remain Phase 10 or future work.
