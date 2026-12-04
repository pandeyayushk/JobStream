# Getting started

This guide starts an isolated local JobStream flow from Windows PowerShell. The repository's disposable Redis service uses host port `6381`, not the development default `6379`.

## Start the isolated Redis service

From the repository root:

```powershell
docker compose -f compose.test-redis.yaml up -d test-redis
$env:JOBSTREAM_REDIS_HOST = '127.0.0.1'
$env:JOBSTREAM_REDIS_PORT = '6381'
$env:JOBSTREAM_TEST_REDIS_URI = 'redis://127.0.0.1:6381'
```

This disposable instance has no persistent volume. Do not change the test URI to an existing development Redis. When finished, stop only this test service with `docker compose -f compose.test-redis.yaml down`.

## Launch the menu

Run:

```powershell
.\js.bat
```

If the JAR is missing, the launcher runs `mvn -DskipTests package` from the repository directory, then starts the interactive menu. Existing JARs are reused. Force a rebuild before entering the menu with `.\js.bat --rebuild`. Java 21 and Maven 3.9+ must be available on `PATH` when a build is needed. The launcher does not run Redis integration tests automatically.

For a full test/package run against the dedicated Redis above:

```powershell
mvn clean package
```

Skipped tests are not verification. The built executable is `target/jobstream-1.0-SNAPSHOT.jar`.

## Manage services from the menu

The main screen reports connection state and presents numbered options for services, submission, Job status, queues, Workers, DLQ, and help. Choose **Manage Services**, then start the Scheduler and one or more Workers. Worker startup prompts for queue and concurrency. Each service runs as an owned background runtime while the shell stays available. The service list shows local Worker IDs, queues, and concurrency; external registered Workers are labeled and are never stopped by this shell.

The Worker must consume the same queue as the submitted Job. Scheduler releases due delayed Jobs and durable retries and performs bounded expired-claim recovery. The API is optional and remains available through the direct `api` command.

## Submit with the wizard

Choose **Submit a Job**. The shell discovers `JobExecutorProvider` registrations from the plugin classpath. If a type has declared input metadata, the wizard prompts for the ordered fields, validates values, and builds the JSON payload. Without metadata, it asks for a raw JSON object. It then asks for queue, priority, and delay, displays a preview, and submits only after confirmation.

If no provider is installed, the menu remains usable and allows manual type/JSON submission. Such a Job can be stored but cannot execute until a Worker has a provider for that type. JobStream does not bundle a production application executor.

On Windows PowerShell 5.1, use the escaped JSON form shown below because its native argument conversion removes ordinary JSON property quotes:

```powershell
$payload = '{\"message\":\"hello\"}'
.\js.bat job submit --type example-task --payload $payload --queue default --priority 3
```

For strings containing spaces and embedded quotes, JSON-escape spaces as `\u0020` and quotes as `\"` to keep the passed argument intact. This is a shell quoting workaround, not a JobStream payload-format change.

## Check a Job

Choose **Check Job Status** and enter its ID, or use the shortcut/direct command:

```powershell
.\js.bat job status JOB_ID
```

The status view includes lifecycle state, priority, retry count/max, timestamps, schedule time, and available failure reason.

## Queue and DLQ operations

Choose **Inspect Queues** to see registered names, size, and up to 20 queued IDs. **View Active Workers** lists live registry entries. **Dead Letter Queue** lists up to 100 Jobs and supports requeue to a selected target or purge after explicit confirmation.

Existing shortcuts remain available: `submit <type> <json>`, `status <id>`, `queue [name]`, `workers`, `dlq`, `requeue <id> [queue]`, `purge`, `help`, `clear`, `exit`.

## Direct process commands

The launcher forwards normal Picocli commands and includes `plugins\` on the classpath:

```powershell
.\js.bat scheduler
.\worker.bat --queue default --concurrency 2
.\js.bat api
.\js.bat job status JOB_ID
```

`worker.bat` starts only a Worker. The API does not start Scheduler or Worker. To build manually without tests, use `mvn -DskipTests package`; for complete test runs, set `JOBSTREAM_TEST_REDIS_URI` to the dedicated disposable loopback Redis described above.

## Graceful shutdown

Choose stop options in the service submenu, exit the shell, or press `Ctrl+C`. The shell closes only runtimes it started. Workers stop claiming and drain under their configured global deadline. Scheduler does not interrupt an active Redis poll; if bounded close expires, it reports the timeout and leaves resources open until the poll naturally ends. Forced termination cannot guarantee graceful settlement.

## Optional API

The `api` command defaults to `127.0.0.1:8080`. Configure a bearer token via `JOBSTREAM_API_AUTH_TOKEN` or `JOBSTREAM_API_AUTH_TOKEN_FILE` for management/readiness protection. Non-loopback binding requires both authentication and `--allow-remote`; remote deployments also need trusted proxy/network controls. Do not put secrets in command arguments or URLs.

## Troubleshooting

- **Launcher build fails:** verify Java 21 and Maven 3.9+ are on `PATH`; Maven's actual output is shown. `js.bat` returns its failure code.
- **No provider configured:** add an application plugin JAR and ServiceLoader descriptor; `js.bat` and `worker.bat` include `plugins\*`.
- **Job remains `PENDING`:** confirm a Scheduler is running.
- **Job is `QUEUED` but not executed:** confirm a Worker uses that queue and has a provider for the Job type.
- **Redis connection refused:** verify configured host, port, and credentials.
- **Redis integration tests:** require `JOBSTREAM_TEST_REDIS_URI` pointing only to a dedicated disposable loopback instance on a non-default port. Never use the development Redis.
