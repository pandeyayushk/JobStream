# Project Structure

This guide describes the implemented Java packages and runtime composition. Phase 10 Steps 0–9 are committed; release verification is **PARTIALLY VERIFIED**, not a production-readiness declaration.

## Repository layout

```text
src/main/java/io/github/pandeyayushk/jobstream/
  Main.java
  api/           HTTP server, authentication, health and management handlers, metrics
  cli/           Picocli commands and process command wiring
  config/        Redis, API, authentication, and runtime configuration
  executor/      Executor API, registrations, results, provider contract
  job/           Immutable Job, JobId, lifecycle statuses
  payload/       Structured immutable payload
  persistence/   Job repository and Redis implementation
  queue/         FIFO priority queue, registry, submission coordination and stores
  retry/         Retry policies and dead-letter abstractions/implementation
  schedule/      Durable scheduler, poller, atomic release and claim recovery
  serialization/ Job serializer and Jackson implementation
  worker/        Worker lifecycle, fenced claims, registry and runtime composition
```

The priority queue implementation lives in `queue`; there is no `priority` package. Runtime and deployment guides are in `docs/guides` and `docs/deployment`.

## Package responsibility and status

| Package | Responsibility | Status |
| --- | --- | --- |
| `job`, `payload` | Immutable domain state, priority, schedule metadata and payload | Implemented |
| `serialization`, `persistence` | Job JSON and revision-aware authoritative persistence | Implemented |
| `queue` | Redis priority ordering, FIFO ties, duplicate protection, queue discovery/backfill and atomic submission | Implemented |
| `schedule` | Durable delayed indexes, bounded poller release, persistent cursor and expired-claim recovery | Implemented |
| `worker` | Fenced claim/lease execution, heartbeat, graceful drain, retry/DLQ disposition | Implemented in `worker run` runtime |
| `executor` | `JobExecutor`, results, provider and typed registrations | Implemented; application providers are external plugins |
| `retry` | Retry policy and DLQ behavior | Implemented in production claim path |
| `api` | JDK HTTP server, bearer auth, health, management endpoints and JSON metrics | Implemented; optional `api` process |
| `cli` | Submission, inspection, Worker, Scheduler, and API commands | Implemented |
| `config` | Validated CLI/environment/default runtime configuration | Implemented; no YAML/properties framework |

## Data and ownership

- The serialized Job record is authoritative; queue/scheduler/DLQ/claim indexes store references or routing metadata.
- `QueueCoordinatorImp` delegates atomic submission to `RedisJobSubmissionStore`, which persists the queued snapshot and inserts its priority reference together.
- Revision-aware writers reject stale Job snapshots.
- `RedisSchedulerPoller` reads authoritative Jobs and atomically transitions each due Job, cleans scheduler indexes, and inserts the target priority reference.
- Worker claims bind source queue identity to a unique fencing token; retry uses the verified source queue and authoritative Job priority.
- API, Scheduler, and Worker own independent Redis clients in separate processes. Each process has process-local metrics; API metrics do not aggregate Worker counters.

```text
CLI/API -> coordinator -> atomic persistence + priority queue -> Worker
Scheduler -> delayed indexes / expired claims -> atomic release or recovery -> priority queue
Worker -> fenced outcome -> completed, durable retry schedule, or DLQ
```

The API performs legacy queue-registry backfill before listening. New queue insertions register names atomically. Startup and deployment behavior are described in [Getting started](../guides/getting-started.md) and [Docker Compose deployment](../deployment/docker-compose.md).

## Runtime boundaries

The packaged JAR's main class remains `JobStreamCli`. `api`, `scheduler`, and `worker run` are separate commands/processes. `worker list` remains the existing inspection command. There is no combined mode and no bundled production executor. Worker requires an application plugin on its classpath.

Phase 10 release verification remains **PARTIALLY VERIFIED**. See the [Phase 10 guide](../versions/v10-deployment-and-hardening/README.md) for remaining outage drills, scans, and application workload validation.
