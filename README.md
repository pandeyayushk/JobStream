# JobStream

JobStream is a Redis-backed distributed job queue written in Java 21. It stores authoritative immutable Job records in Redis and runs API, Scheduler, and Worker processes independently.

## What it does

- Persists Jobs and queue/scheduler state in Redis.
- Dispatches numeric priorities (higher first), with FIFO ordering among equal priorities.
- Supports immediate and durable delayed submission, including retry scheduling and expired Worker claim recovery.
- Runs API, Scheduler, and Worker as separate processes.
- Provides a Picocli command line and an optional authenticated HTTP management API.
- Includes Docker Compose deployment with persistent Redis storage.

Delivery is at least once when a Worker crashes or a lease expires. An executor may repeat an external side effect if it completed that effect but did not persist Job completion. Handlers should be idempotent where duplicate effects matter.

## Architecture

```text
CLI / HTTP API ──> Redis Job records and indexes <── Scheduler
                           ▲                         │
                           │ ready Job IDs            │ delayed release / claim recovery
                           └──────── Worker <────────┘
                                      │
                                      └── application-provided JobExecutor
```

Redis is the shared persistence and coordination service. The Job record is authoritative; queue and scheduler structures hold JobId references. The API manages and inspects state but does not execute Jobs or start the Scheduler/Worker.

## Requirements

- Java 21
- Maven 3.9+
- Redis for JobStream processes
- An application-provided `JobExecutorProvider` plugin to run a Worker against real Job types

## Build and quick start

On Windows, start the interactive menu with:

```powershell
.\js.bat
```

If the executable JAR is missing, `js.bat` builds it with `mvn -DskipTests package`; an existing JAR is reused. Use `js.bat --rebuild` to explicitly rebuild and then open the menu. To rebuild and run a direct command, use `mvn -DskipTests package` followed by the command. `Java 21` and Maven 3.9+ must be on `PATH` when a build is required.

The menu can start/stop a Scheduler and multiple Workers, guide Job submission using any plugin-provided input definitions, inspect Jobs/queues/Workers, and manage the DLQ. Put application provider JARs in `plugins\`; `js.bat` and `worker.bat` include them on the ServiceLoader classpath. With no provider, raw Job submission remains available, but no Worker can execute an unregistered type.

The full Windows flow, including a disposable Redis service, is in [Getting started](docs/guides/getting-started.md). `mvn clean package` runs Redis integration tests and requires `JOBSTREAM_TEST_REDIS_URI` pointing to a dedicated disposable loopback Redis on a non-default port first. Never run tests against an existing development Redis. To package without running tests, use `mvn -DskipTests package`; skipped tests are not verification.

Direct commands remain available:

```powershell
.\js.bat job status JOB_ID
.\js.bat scheduler
.\js.bat api
java -jar target/jobstream-1.0-SNAPSHOT.jar --help
java -jar target/jobstream-1.0-SNAPSHOT.jar api --help
```

Use the `js.bat` classpath launcher when a command needs application plugins. `java -jar` is suitable for commands that do not need external provider JARs.

## Redis configuration

The default Redis endpoint is `localhost:6379`. Configure connection details with global CLI options before the subcommand (for example `--host` and `--port`) or the supported `JOBSTREAM_REDIS_*` environment settings. Optional credentials use `JOBSTREAM_REDIS_PASSWORD` or `JOBSTREAM_REDIS_PASSWORD_FILE`; do not pass passwords as command-line arguments. Configuration precedence, defaults, and secret handling are described in [Configuration](docs/requirements/configuration.md).

## Submit and inspect Jobs

Immediate submission:

Windows PowerShell 5.1 requires escaping quotes passed to native programs. For a minimal payload:

```powershell
$payload = '{\"reportId\":\"r-42\"}'
java -jar target/jobstream-1.0-SNAPSHOT.jar job submit --type report --payload $payload --queue default --priority 10
```

Delayed submission (delay in milliseconds):

```powershell
$payload = '{\"reportId\":\"r-43\"}'
java -jar target/jobstream-1.0-SNAPSHOT.jar job submit --type report --payload $payload --queue default --delay-ms 30000
```

Use the ID printed by submission to inspect the authoritative Job:

```text
java -jar target/jobstream-1.0-SNAPSHOT.jar job status <jobId>
```

The selected queue must match the queue consumed by a Worker. A Scheduler must be running to release delayed Jobs and durable retries.

## Optional HTTP API

Run `java -jar target/jobstream-1.0-SNAPSHOT.jar api`. It defaults to `127.0.0.1:8080`; the API does not start Scheduler or Worker processes. Health endpoints, Job management, queue/worker/DLQ inspection, and JSON metrics are available as documented in [HTTP API requirements](docs/requirements/http-api.md). Bearer authentication is configured with exactly one of `JOBSTREAM_API_AUTH_TOKEN` or `JOBSTREAM_API_AUTH_TOKEN_FILE`. Remote binding requires explicit opt-in and authentication; production remote access also needs a trusted TLS-terminating proxy or equivalent network controls.

## Implement an executor

JobStream does not include an application-specific production executor. Implement `JobExecutor`, register Job type mappings from `JobExecutorProvider`, and package the provider descriptor in a plugin JAR. Start `worker run` with the plugin JAR on the classpath. See [Creating executors](docs/guides/creating-executors.md) for the exact contract and Windows/Compose notes.

## Configuration and troubleshooting

- `JOBSTREAM_REDIS_HOST` and `JOBSTREAM_REDIS_PORT` select Redis.
- `JOBSTREAM_WORKER_QUEUE`, `JOBSTREAM_WORKER_CONCURRENCY`, and `JOBSTREAM_WORKER_SHUTDOWN_TIMEOUT_MS` configure Worker runtime defaults.
- `JOBSTREAM_SCHEDULER_POLL_INTERVAL_MS` and `JOBSTREAM_SCHEDULER_BATCH_SIZE` configure Scheduler polling.
- `JOBSTREAM_API_BIND_ADDRESS`, `JOBSTREAM_API_PORT`, and the API token settings configure the API.
- A Worker startup message that no provider is configured means a plugin is missing or its `META-INF/services` entry is invalid.
- Jobs remaining delayed require a running Scheduler; ready Jobs require a Worker consuming their queue.
- CLI integration tests require a dedicated disposable loopback Redis on a non-default port via `JOBSTREAM_TEST_REDIS_URI`. Never point these tests at a development Redis.

## Documentation

- [Getting started](docs/guides/getting-started.md)
- [Creating executors](docs/guides/creating-executors.md)
- [Architecture overview](docs/architecture/system-overview.md)
- [Job lifecycle](docs/architecture/job-lifecycle.md)
- [CLI requirements](docs/requirements/cli.md)
- [Configuration requirements](docs/requirements/configuration.md)
- [Executor system](docs/requirements/executor-system.md)
- [Docker Compose deployment](docs/deployment/docker-compose.md)
- [Phase 10 guide and release status](docs/versions/v10-deployment-and-hardening/README.md)

## Current status

Phase 10 implementation Steps 0–9 have been committed. The current final release gate is **PARTIALLY VERIFIED**; this project is not declared production-ready. Outstanding release checks include vulnerability scans, Redis interruption during active Worker settlement and Scheduler release, and validation with an application-specific production executor. The Docker deployment and a test-only executor fixture do not provide a production application handler.

## Roadmap

| Phase | Name | Status |
| --- | --- | --- |
| 0–9 | Core queue, scheduling, Worker, CLI, observability and HTTP API | Complete |
| 10 | Deployment and Production Hardening | Implementation Steps 0–9 committed; release gate partially verified |

## Redis integration tests

Set `JOBSTREAM_TEST_REDIS_URI` to a dedicated disposable Redis instance bound to loopback on a non-default port. CLI integration tests use that same configured host and port. See [Docker Compose deployment](docs/deployment/docker-compose.md#redis-integration-tests) for the isolation requirement. Do not run integration tests against an existing development Redis.
