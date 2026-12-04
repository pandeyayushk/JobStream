# Command Line Interface (CLI) Requirements

## Purpose

Expose JobStream submission, inspection, and independent process runtimes through Picocli.

## Commands

- `job submit --type <type> (--payload <json-object> | --payload-file <utf8-json-file>) [--queue <name>] [--priority <int>] [--delay-ms <long>]`: submits via the existing coordinator. Exactly one payload source is required. Queue defaults to `default`, priority to `0`, and delay to `0`. Positive delay creates a `PENDING` Job with durable scheduler indexes.
- `job status <jobId>`: reads the authoritative persisted Job and displays status, retry data, timestamps, and available failure diagnostics.
- `queue size <name>` and `queue peek <name> [--limit <n>]`: inspect a regular priority queue.
- `worker list`: inspect active Worker registrations.
- `worker run [--queue <name>] [--concurrency <n>] [--shutdown-timeout-ms <ms>]`: run a Worker. An application `JobExecutorProvider` must be available on its runtime classpath.
- `scheduler [--poll-interval-ms <ms>] [--batch-size <n>]`: run delayed release and bounded expired-claim recovery.
- `api [--bind-address <address>] [--api-port <port>] [--allow-remote]`: run the optional management HTTP API.
- `dlq list [--offset <n>] [--limit <n>]`, `dlq requeue <jobId> --target-queue <name>`, and `dlq purge`: inspect/manage dead letters; purge prompts before removing populated entries.

Inspect exact current options with `java -jar target/jobstream-1.0-SNAPSHOT.jar --help` and each command's `--help`.

## Runtime behavior

Root options include `--host`, `--port`, and Redis timeout settings; place them before the subcommand. Redis defaults to `localhost:6379`. The runtime does not support selecting a Redis database. Help/version work without connecting to Redis. With no subcommand, the CLI starts its interactive shell.

Configuration precedence is CLI option, then supported environment variable, then documented default. Redis passwords and API tokens are environment/file configured only and are not accepted as arguments. See [configuration](configuration.md).

`worker list` is inspection; it is not replaced by `worker run`. API, Scheduler, and Worker are separate process lifetimes. The API does not start either runtime. Scheduler must run for delayed Jobs and durable retries to be released; a Worker must consume the selected queue and have a provider for the Job type.

With no arguments, `JobStreamCli` starts a numbered interactive menu: Manage Services, Submit a Job, Check Job Status, Inspect Queues, View Active Workers, Dead Letter Queue, Configuration and Help, and `0. Exit`. The submit wizard distinguishes a registered type, deliberate raw JSON selection, cancellation, and invalid selection; invalid input reprompts. It discovers provider registrations through `ServiceLoader`, prompts using optional input metadata, and uses raw JSON only after explicit selection or when the selected registration has no metadata. With no providers, the user can explicitly choose manual Job type and JSON entry.

The service menu manages one Scheduler and multiple shell-owned Workers in the background. The service view reports observed runtime states (`RUNNING`, `STOPPING`, `STOPPED`, or `FAILED` where detectable) and Worker queue/concurrency. Registered external Workers are displayed separately and are never stopped by the shell. Shell exit and Ctrl+C request cleanup of owned runtimes using their existing graceful shutdown behavior.

Existing one-line shortcuts (`submit`, `status`, `queue`, `workers`, `dlq`, `requeue`, `purge`, `help`, `clear`, `exit`) remain available.

On Windows, `js.bat` resolves the repository JAR and `plugins\` paths relative to its own location. It builds a missing JAR with `mvn -DskipTests package`, avoids rebuilding an existing JAR, and accepts `--rebuild` as an explicit menu rebuild option. It uses an application-plus-plugins classpath and forwards ordinary Picocli arguments. `worker.bat` uses the same plugin classpath and build behavior for standalone Worker startup. A launcher build skips tests; it is not a substitute for test verification. Help and build do not open a Redis connection.

## Submission validation

Job payloads are JSON objects. Negative delays and positive delays below one millisecond are rejected; zero is immediate. Numeric priority accepts Java `int` values, including negatives. Due times outside Redis's exact epoch-millisecond score range are rejected. HTTP submission retains its existing contract and does not accept CLI priority/delay options.

## Redis integration tests

Integration tests require `JOBSTREAM_TEST_REDIS_URI` pointing to a dedicated disposable loopback Redis on a non-default port. CLI integration tests receive that same configured host and port. Never target an existing development Redis.
