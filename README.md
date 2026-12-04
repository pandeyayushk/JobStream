# JobStream

A learning-oriented, production-minded distributed job queue written in Java, backed by Redis.

## What is JobStream?

JobStream is a distributed job queue system designed to explore and implement core concepts of distributed systems: job lifecycle management, persistent queuing, concurrent worker processing, retry mechanisms, and operational observability.

The project is being built incrementally, phase by phase, with thorough documentation guiding every step.

## Current Status

**Phase 10 — Deployment & Production Hardening (Steps 0–9 committed; release gate partially verified)**

- Java 21 and Maven project: `io.github.pandeyayushk:jobstream:1.0-SNAPSHOT`
- Domain model: `JobId`, `JobStatus`, `Payload`, and `Job`
- JSON serialization via Jackson Databind 3.3.0, without Jackson annotations on domain classes
- Redis persistence via Jedis 8.0.1 `RedisClient`, with authoritative job records and secondary status indexes
- Numeric priority queueing via `JobQueue`, `RedisJobQueue`, and `RedisPriorityQueueStore`; Redis Sorted Sets order higher integer priorities first, with FIFO order for equal priorities
- Durable delayed scheduling via `JobScheduler` and `RedisJobScheduler`; scheduler indexes store JobIds and destination queue names while Job records remain authoritative
- Bounded `SchedulerPoller.pollOnce(batchSize)` with injected Clock, atomic per-Job release, revision updates, and a persistent rotating cursor
- Revision-based optimistic concurrency for Job writes; stale snapshots are rejected and repository/submission operations return persisted Job snapshots
- Legacy active queue Lists migrate to the priority ZSET on first queue use; the dead-letter queue remains a Redis List
- Atomic queue submission through `QueueCoordinator` and `RedisJobSubmissionStore`, using Redis Lua compare-and-set
- Worker lifecycle, registry, TTL heartbeat, graceful shutdown, and bounded concurrent processing
- Type-based execution through `ExecutorRegistry` and `JobExecutor`, with `ExecutionResult` outcomes persisted by Worker
- Retry policies: no retry, fixed delay, and exponential backoff with jitter
- Durable, claim-fenced Worker retry disposition with Scheduler-managed due release; a legacy non-claim Worker path still has an in-memory timer
- Retry state persisted as part of each Job record
- Redis Dead-Letter Queue (DLQ), failure handling, inspection, purge, and manual requeue
- Picocli CLI for job submission/status, queue inspection, worker listing, and DLQ operations
- Runnable HTTP API via `jobstream api`, with health, job management, queue, worker, and DLQ endpoints
- JSON `/metrics` endpoint with process-local counters and Redis-backed queue-depth and active-worker gauges
- Phase 10 runtime configuration, independently runnable scheduler and Worker processes, fenced claims, and bounded shutdown
- CLI priority and delayed submission through atomic persistence and the durable scheduler
- Optional bearer authentication for API management/readiness routes, with loopback compatibility when no token is configured
- Docker Compose deployment with persistent authenticated Redis, an authenticated API, an independent scheduler, and an opt-in plugin-dependent Worker

Phase 10 implementation milestones Steps 0–9 have been committed. The release gate remains **PARTIALLY VERIFIED**; the project is not being described as production-ready.

Phase 9 is complete. Its counters are process-local and do not aggregate across separate API and Worker processes. The API runs on loopback by default; when a token is configured, management and readiness routes require bearer authentication while liveness remains open. Loopback without a token remains available for local development.

The following integrations and capabilities remain deferred:

- TLS termination inside JobStream, API rate limiting, and trusted-proxy identity handling.
- Cluster-wide metrics and Prometheus exposition.
- Application-specific job executors and workload integrations.

The production Worker still requires an application-owned executor provider. The project is not presented as production-ready.

## Technology Stack

| Component | Technology |
|---|---|
| Language | Java 21 LTS |
| Build System | Apache Maven |
| Testing | JUnit 5 |
| Serialization | Jackson Databind 3.3.0 |
| Persistence | Redis via Jedis 8.0.1 |
| HTTP server | JDK `com.sun.net.httpserver.HttpServer` |
| Queue Backend | Redis Sorted Sets for priority queues; Redis Set for queue-name registry; Redis Lists for legacy queue migration and the DLQ |

## Requirements

- JDK 21
- Apache Maven 3.8+
- A dedicated disposable loopback Redis instance on a non-default port for Redis integration tests. Set `JOBSTREAM_TEST_REDIS_URI` to its `redis://127.0.0.1:<port>` URI (database 0 only). Never run integration tests against an existing development Redis instance.

```powershell
java -version
mvn -version
```

## Build

```powershell
mvn clean package
```

## Test

```powershell
mvn test
```

Redis integration tests require `JOBSTREAM_TEST_REDIS_URI` to point to a dedicated disposable loopback Redis instance on a non-default port. The CLI integration tests explicitly inherit that instance's host and port. Do not point this variable at an existing development Redis service.

## Run

```powershell
mvn clean package
java -jar target/jobstream-1.0-SNAPSHOT.jar --help
java -jar target/jobstream-1.0-SNAPSHOT.jar api --help
java -jar target/jobstream-1.0-SNAPSHOT.jar api
```

The API listens on `127.0.0.1:8080` by default and requires Redis. Configure the Redis password through `JOBSTREAM_REDIS_PASSWORD`; do not pass it as a command-line argument. Configure optional API bearer authentication with exactly one of `JOBSTREAM_API_AUTH_TOKEN` or `JOBSTREAM_API_AUTH_TOKEN_FILE`; never pass tokens in CLI arguments or URLs. Non-loopback binding requires a configured token, `--allow-remote`, and trusted proxy/network controls.

### Interactive CLI (Windows)

Build the executable JAR and start the interactive shell:

```powershell
mvn clean package
.\js.bat
```

The shell connects to Redis at `localhost:6379` by default. The one-shot Picocli commands remain available by passing arguments, for example `java -jar target/jobstream-1.0-SNAPSHOT.jar --help`. To run `js.bat` from any directory, add the JobStream project directory to your Windows `PATH`. For the current PowerShell session, use `$env:Path += ";C:\path\to\JobStream"`; replace the example with the actual project directory. For a persistent entry, add that directory under **Environment Variables > Path** in Windows Settings.

### HTTP API

Start the API from the packaged executable JAR:

```powershell
java -jar target/jobstream-1.0-SNAPSHOT.jar api
```

The API binds to `127.0.0.1:8080` by default. Set Redis host and port with the existing root options (before `api`), and set `JOBSTREAM_REDIS_PASSWORD` in the process environment when Redis requires authentication:

```powershell
$env:JOBSTREAM_REDIS_PASSWORD = "your-secret"
java -jar target/jobstream-1.0-SNAPSHOT.jar --host redis.internal --port 6379 api --bind-address 127.0.0.1 --api-port 8080
```

Use `api --help` to see API options. Non-loopback binding requires both a configured bearer token and the explicit `--allow-remote` option, and prints a warning. TLS must terminate at a trusted proxy and network access must be restricted; bearer authentication alone is not a public-exposure boundary. API counters are process-local. A separate Worker process maintains independent counters that the API does not aggregate.

At API startup, the application scans legacy active-queue List keys and priority-queue Sorted Set keys to backfill `jobstream:queues` before accepting requests. New active queue insertions register names atomically. The scheduler poller and a production Worker runtime are not started by this command.

## Documentation

JobStream uses a structured documentation system to guide development:

| Directory | Purpose |
|---|---|
| `docs/requirements/` | What the system must do |
| `docs/architecture/` | How the system is structured |
| `docs/decisions/` | Why architectural choices were made (ADRs) |
| `docs/versions/` | Phase-by-phase implementation guides |

### Key Documents

- [Project Structure](docs/architecture/project-structure.md) - Canonical package and repository layout
- [System Overview](docs/architecture/system-overview.md) - High-level architecture
- [Job Lifecycle](docs/architecture/job-lifecycle.md) - Job states and transitions
- [Phase 6 Reliability & Retry](docs/versions/v6-reliability-and-retry/README.md) - Implemented retry and DLQ behavior
- [Phase 7 CLI](docs/versions/v7-cli/README.md) - Implemented Picocli operational commands
- [Phase 8 Scheduling & Priority](docs/versions/v8-scheduling-and-priority/README.md) - Priority queue and durable scheduler infrastructure, integrated by the Phase 10 Worker and Scheduler runtimes
- [Phase 9 Observability & HTTP API](docs/versions/v9-observability-and-http-api/README.md) - Complete; runnable management API and metrics
- [Phase 10 Deployment & Production Hardening](docs/versions/v10-deployment-and-hardening/README.md) - Steps 0–9 committed; release gate partially verified
- [Docker Compose deployment](docs/deployment/docker-compose.md) - Verified local container topology, secret provisioning, health checks, and operations
- [ADR Index](docs/decisions/README.md) - Architecture decision records

## Development Roadmap

| Phase | Name | Status |
|---|---|---|
| 0–8 | Existing completed phases | Complete |
| 9 | Observability & HTTP API | Complete |
| 10 | Deployment & Production Hardening | Implementation Steps 0–9 committed; release gate partially verified |

Phase 10 includes CLI priority and delayed submission, API bearer authentication, independent API/Scheduler/Worker processes, and Docker Compose deployment. A Worker still requires an application-provided executor plugin. Outstanding release checks and the application-specific executor are listed in the [Phase 10 guide](docs/versions/v10-deployment-and-hardening/README.md); the partial verification status must not be interpreted as production readiness.

## Development Philosophy

JobStream follows a **build-first** approach:

```
READ -> UNDERSTAND -> DESIGN -> IMPLEMENT -> TEST -> REVIEW -> VALIDATE -> MERGE
```

The documentation guides the developer through each phase. AI assistance is reserved for architecture review, debugging, concurrency problems, and design trade-offs - not for routine questions about what to build next.

## Git Workflow

```
master (default branch; stable milestones)
  └── phase-N-name (implementation branch)
       └── implement -> test -> review -> validate -> merge
```

## License

This project is a personal learning and portfolio project.
