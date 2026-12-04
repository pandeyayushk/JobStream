# Getting started

This guide starts an isolated local Redis-backed JobStream flow from Windows PowerShell. It uses the repository's disposable Redis service on host port `6381`, never a development Redis on `6379`.

## 1. Build JobStream

From the repository root, start the disposable Redis service:

```powershell
docker compose -f compose.test-redis.yaml up -d test-redis
$env:JOBSTREAM_REDIS_HOST = '127.0.0.1'
$env:JOBSTREAM_REDIS_PORT = '6381'
$env:JOBSTREAM_TEST_REDIS_URI = 'redis://127.0.0.1:6381'
```

This dedicated instance has no persistent volume and is intended for local development and tests. Do not change the URI to an existing Redis instance. After finishing this local session, stop only this Compose project with `docker compose -f compose.test-redis.yaml down`.

Build JobStream and run tests against that dedicated instance:

```powershell
mvn clean package
```

The executable JAR is `target/jobstream-1.0-SNAPSHOT.jar`. If you only need to package without running tests, `mvn -DskipTests package` does not require the test Redis; skipped tests are not verification.

## 2. Configure application Redis if needed

The commands in this guide use the disposable instance at `127.0.0.1:6381`. In another setup, configure the application Redis endpoint explicitly. To use a different authorized endpoint for this terminal session:

```powershell
$env:JOBSTREAM_REDIS_HOST = '127.0.0.1'
$env:JOBSTREAM_REDIS_PORT = '6380'
```

Optional Redis authentication is configured through `JOBSTREAM_REDIS_PASSWORD` or `JOBSTREAM_REDIS_PASSWORD_FILE`, not CLI arguments. See [configuration requirements](../requirements/configuration.md) for supported settings and precedence.

## 3. Provide an executor plugin

The Worker refuses to start if it cannot discover a `JobExecutorProvider`. Build an application plugin JAR following [Creating executors](creating-executors.md), and put it in the repository's `plugins\` directory. The plugin must register the job type used in your submission.

## 4. Start Scheduler and Worker

Open two additional PowerShell terminals in the repository root. In the first:

```powershell
java -jar target/jobstream-1.0-SNAPSHOT.jar scheduler
```

In the second, with the provider JAR already in `plugins\`:

```powershell
.\worker.bat --queue default --concurrency 2
```

Scheduler and Worker are independent processes and each opens its own Redis client. Scheduler releases delayed Jobs, schedules retries, and performs bounded expired-claim recovery. Worker executes Jobs only for job types registered by its loaded providers. The queue on the Worker must match the submitted Job's queue.

## 5. Submit a Job and inspect it

In another terminal, submit an immediate Job. Replace `example-task` with a type registered by your plugin:

```powershell
$payload = '{\"message\":\"hello\"}'
java -jar target/jobstream-1.0-SNAPSHOT.jar job submit --type example-task --payload $payload --queue default
```

The CLI prints the Job ID. Check its persisted state with:

```powershell
java -jar target/jobstream-1.0-SNAPSHOT.jar job status <jobId>
```

To submit a delayed Job, add `--delay-ms 30000` (or another positive duration in milliseconds). It begins in `PENDING`; the Scheduler releases it to the ready queue when due.

## 6. Optional API

Start the API in its own terminal:

```powershell
java -jar target/jobstream-1.0-SNAPSHOT.jar api
```

It binds to `127.0.0.1:8080` by default and provides management endpoints. Starting the API does not start a Scheduler or Worker. Configure a bearer token through `JOBSTREAM_API_AUTH_TOKEN` or `JOBSTREAM_API_AUTH_TOKEN_FILE` to protect management and readiness endpoints. Do not put tokens in command history or URLs.

## 7. Stop processes

Use `Ctrl+C` in each terminal. Worker stops new claims and drains according to its configured global shutdown deadline. Scheduler waits for an active bounded Redis operation rather than interrupting it; a bounded shutdown timeout can leave its daemon polling thread and Redis client alive until that poll naturally finishes, while allowing JVM shutdown to proceed. Forced termination cannot guarantee graceful settlement.

## Troubleshooting

- **No provider configured:** check the plugin JAR, service descriptor path, and that Worker starts with `worker.bat` or an equivalent classpath containing the plugin JAR.
- **Job remains `PENDING` with a scheduled time:** ensure Scheduler is running.
- **Job is `QUEUED` but does not execute:** ensure a Worker is running for the same queue and has an executor registered for the Job type.
- **Redis connection refused:** verify the configured host, port, and credentials. Do not change the production defaults merely to accommodate a test.
- **PowerShell 5.1 JSON quoting:** its native argument conversion strips JSON property quotes in a normal single-quoted variable. The escaped form shown above was verified to reach JobStream's JSON parser. For values containing spaces and embedded double quotes, encode JSON whitespace as `\u0020` and embedded string quotes as `\"` so the argument contains no literal spaces; this form was also verified to parse. Newer PowerShell versions may not require this workaround. `worker.bat` is only for Worker startup; submit Jobs using the JAR command.

For test Redis isolation, use only a dedicated disposable loopback Redis on a non-default port through `JOBSTREAM_TEST_REDIS_URI`; see [deployment notes](../deployment/docker-compose.md#redis-integration-tests).
