# JobStream

JobStream is a Java job-queue engine for applications that need to store work reliably and process it in the background. It uses Redis to persist Jobs and coordinate named queues, scheduling, retries, and Worker ownership across independent processes.

Applications provide the business logic: a plugin registers the Job types it can execute. JobStream supplies the queue, Scheduler, Worker, and lifecycle infrastructure around those handlers.

## Features

- Redis-backed Job persistence and lifecycle tracking.
- Named queues with numeric priority ordering; higher priorities run first and ties preserve FIFO order.
- Immediate and durable delayed Job submission.
- A Scheduler that releases delayed Jobs and durable retries when due, and recovers expired Worker claims.
- Concurrent Workers with fenced claims, graceful shutdown, and a Dead Letter Queue for terminal failures.
- Java `ServiceLoader` discovery for application executor plugins.
- A numbered interactive CLI with an optional metadata-driven Job submission wizard.
- An optional authenticated HTTP management API.
- Docker Compose deployment for separate API, Scheduler, Worker, and Redis services.

## Requirements

- Java 21. Maven 3.9 or later is needed when building from source or when a launcher needs to build a missing JAR.
- A reachable Redis instance. The default endpoint is `localhost:6379`; configure it with `JOBSTREAM_REDIS_HOST` and `JOBSTREAM_REDIS_PORT` when needed.
- An application executor plugin is required for a Worker to execute application Job types. JobStream does not bundle an email, payment, report, or other application-specific executor.
- The supplied `.bat` launchers are for Windows PowerShell and resolve project paths relative to their own location. An existing packaged JAR can be reused without rebuilding.

## First-time startup

Start or configure a normal development Redis instance, then open PowerShell at any location and run the launcher:

```powershell
.\js.bat
```

If `target\jobstream-1.0-SNAPSHOT.jar` is missing, the launcher builds it using `mvn -DskipTests package`, then opens the interactive menu. It does not run the Redis integration suite. To force a rebuild before opening the menu:

```powershell
.\js.bat --rebuild
```

The CLI defaults to Redis at `localhost:6379`. Set connection variables in the current PowerShell session when using another Redis endpoint:

```powershell
$env:JOBSTREAM_REDIS_HOST = '127.0.0.1'
$env:JOBSTREAM_REDIS_PORT = '6379'
```

Redis credentials use `JOBSTREAM_REDIS_PASSWORD` or `JOBSTREAM_REDIS_PASSWORD_FILE`; never put secrets in command arguments. See [configuration](docs/requirements/configuration.md) for all settings and precedence.

Normal JobStream use does not require the test Redis service. Integration tests require `JOBSTREAM_TEST_REDIS_URI` pointing to a dedicated disposable Redis bound to loopback on a non-default port. The CLI integration tests use that same host and port. Never run tests against a normal development Redis. See the [Compose Redis test notes](docs/deployment/docker-compose.md#redis-integration-tests).

On Windows, run the full test suite with `.\test.bat`. It starts the separate test Redis on `127.0.0.1:6381`, pins both test and application Redis settings to that endpoint, and runs Maven's complete test phase. The test Redis stays running for another run. Use `.\test-redis.bat stop` to stop it, `.\test-redis.bat start` to start it again, and `.\test-redis.bat status` to check it. These commands do not start, stop, or clear the development Redis on port 6379.

## Interactive CLI

With no command arguments, `js.bat` opens this menu:

```text
1. Manage Services
2. Submit a Job
3. Check Job Status
4. Inspect Queues
5. View Active Workers
6. Dead Letter Queue
7. Configuration and Help
0. Exit
```

### 1. Manage Services

Start one Scheduler and one or more Workers without leaving the menu. Worker startup asks for a queue (default `default`) and concurrency (default `4`). View shell-managed runtime states and registered Workers, then stop only services started by this shell. External Workers are identified separately and are never stopped by the shell. Scheduler and Workers use their existing graceful shutdown lifecycles; exiting the shell also requests cleanup of its managed services.

### 2. Submit a Job

The wizard discovers installed `JobExecutorProvider` implementations. Choose a registered Job type, fill in its declared fields, then choose queue, numeric priority, and optional delay. Review the payload preview and confirm to submit; the resulting Job ID is shown.

Optional plugin metadata controls the field prompts and validation. A plugin without metadata can be selected and given a raw JSON object. When no providers are installed, choose manual input to submit a Job type and JSON payload. The Job can be stored, but it cannot execute until an application Worker has a provider registered for that type.

An application-owned email plugin might declare `from`, `to`, `subject`, and `body` fields for an `email.send` Job. This is an example only: JobStream does not include a production email executor. Do not put API keys, passwords, or other secrets in Job payloads.

### 3. Check Job Status

Enter the Job ID returned during submission. The view shows the persisted type, lifecycle status, priority, retry count, timestamps, scheduled time when present, and available failure reason.

### 4. Inspect Queues

The menu lists registered queue names, reads each queue's current size, and can show queued Job IDs. Queue size and contents are point-in-time observations; the queue can change while you inspect it.

### 5. View Active Workers

See Worker registrations whose heartbeat is currently present, along with stored status and start time. Workers started by this shell are annotated with their queue and concurrency; other registrations are marked external. Registry visibility does not prove that a Worker is making progress on a Job.

### 6. Dead Letter Queue

List dead Jobs, choose a Job to requeue to a target queue, or purge the DLQ. Purge requires explicit confirmation. Requeueing does not count as a new submission or a new DLQ move.

### 7. Configuration and Help

Review effective Redis, Worker, Scheduler, and API defaults, then view command shortcuts and help.

### 0. Exit

The shell closes the Scheduler and Workers it started, then closes its own CLI resources. It does not stop external processes. Workers drain under their configured shutdown deadline; unfinished claims remain recoverable by the Scheduler after lease expiry.

The following shortcuts remain available in the shell: `submit`, `status`, `queue`, `workers`, `dlq`, `requeue`, `purge`, `help`, `clear`, and `exit`.

## Normal operating workflow

1. Start Redis and configure `JOBSTREAM_REDIS_HOST` / `JOBSTREAM_REDIS_PORT` if it is not at the default endpoint.
2. Run `.\js.bat` and choose **Manage Services**.
3. Start the Scheduler if you will use delayed Jobs or durable retries.
4. Start a Worker for the queue that should consume the Jobs.
5. Choose **Submit a Job**, select the type, and fill in the fields.
6. Review the preview and confirm submission.
7. Use **Check Job Status** with the returned Job ID.

Immediate Jobs are atomically submitted to a ready queue for Workers. Delayed Jobs and durable retries wait in Scheduler indexes until due; the Scheduler must be running to release them. The Worker must consume the same queue selected at submission.

## Direct CLI commands

Use `js.bat` for direct Picocli commands; it includes the `plugins\*` classpath:

```powershell
.\js.bat --help
.\js.bat job --help
.\js.bat job submit --type example-task --payload '{}'
.\js.bat job submit --type example-task --payload-file .\payload.json
.\js.bat job status JOB_ID
.\js.bat scheduler
.\worker.bat --queue default --concurrency 2
.\js.bat api
```

`worker.bat` starts a standalone Worker and also includes `plugins\*`. Commands can also be run from the packaged JAR with `java -jar`, but the JAR-only classpath does not load external plugin JARs. Use the launcher (or an explicit classpath) for plugin discovery.

For Windows PowerShell 5.1, avoid passing JSON quotes through native argument conversion. Write JSON to a UTF-8 file and use `--payload-file`:

```powershell
$payload = ConvertTo-Json -InputObject @{ message = 'hello' } -Compress
$payloadPath = Join-Path $PWD 'job-payload.json'
[IO.File]::WriteAllBytes($payloadPath, [Text.Encoding]::UTF8.GetBytes($payload))
.\js.bat job submit --type example-task --payload-file $payloadPath --queue default --priority 3
```

The same `--payload-file` option works when invoking the JAR directly. The option reads a UTF-8 JSON object from the given path; `--payload` and `--payload-file` are mutually exclusive.

## Create an application executor plugin

Application developers implement their own `JobExecutor`, register Job types through `JobExecutorProvider`, and package the provider in a plugin JAR. Optional input metadata lets the interactive wizard generate forms for those types. JobStream owns queue infrastructure; application teams own business logic, external integrations, and their secret configuration.

Follow the [executor plugin guide](docs/guides/creating-executors.md) for implementation, the exact ServiceLoader descriptor, packaging, and installation in `plugins\`.

## Architecture overview

```text
CLI / optional HTTP API ---> Redis <--- Scheduler
                              ^  ^
                              |  +------ Workers ---> application executor plugin
                              +--------- Job records, queues, schedules, claims
```

Redis stores authoritative Jobs and coordinates queue, schedule, and claim indexes. The Scheduler releases due work and recovers expired claims. Workers claim and execute registered Job types. The optional API manages and inspects state; it does not execute Jobs or automatically start the Scheduler or Workers.

See the [architecture overview](docs/architecture/system-overview.md) and [Job lifecycle](docs/architecture/job-lifecycle.md) for more detail.

## Configuration and security

Common environment settings include:

- `JOBSTREAM_REDIS_HOST`, `JOBSTREAM_REDIS_PORT`, `JOBSTREAM_REDIS_PASSWORD`, and `JOBSTREAM_REDIS_PASSWORD_FILE`.
- `JOBSTREAM_WORKER_QUEUE`, `JOBSTREAM_WORKER_CONCURRENCY`, and `JOBSTREAM_WORKER_SHUTDOWN_TIMEOUT_MS`.
- `JOBSTREAM_SCHEDULER_POLL_INTERVAL_MS` and `JOBSTREAM_SCHEDULER_BATCH_SIZE`.
- `JOBSTREAM_API_BIND_ADDRESS`, `JOBSTREAM_API_PORT`, `JOBSTREAM_API_AUTH_TOKEN`, and `JOBSTREAM_API_AUTH_TOKEN_FILE`.

Keep credentials in environment variables or secret files, not command arguments, URLs, Job payloads, or plugin archives. The API binds to loopback by default. Remote API access requires explicit opt-in and a configured bearer token, and production deployment also requires trusted TLS termination and network controls. See [HTTP API requirements](docs/requirements/http-api.md) and [configuration requirements](docs/requirements/configuration.md).

## Guarantees and limitations

- Delivery is at least once. A crash after an external side effect but before durable completion can cause an executor to run again. Use application idempotency or deduplication when duplicate effects matter; exactly-once external execution is not guaranteed.
- JobStream requires Redis availability. Redis persistence such as AOF helps with process/container restarts but is not a backup or a guarantee against host or volume loss.
- Metrics counters are process-local; separate API and Worker processes do not aggregate their counters into a cluster-wide total.
- JobStream does not bundle production application-specific executors. A Worker needs a plugin for the Job types it should execute.
- JobStream does not terminate TLS inside the API. Remote deployments must protect the API with a trusted proxy or equivalent network boundary.

## Documentation

- [Getting started](docs/guides/getting-started.md)
- [Creating executor plugins](docs/guides/creating-executors.md)
- [Architecture overview](docs/architecture/system-overview.md)
- [Job lifecycle](docs/architecture/job-lifecycle.md)
- [CLI reference](docs/requirements/cli.md)
- [Configuration](docs/requirements/configuration.md)
- [Executor system](docs/requirements/executor-system.md)
- [HTTP API](docs/requirements/http-api.md)
- [Docker Compose deployment](docs/deployment/docker-compose.md)
