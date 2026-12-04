# Configuration Requirements

## Purpose

Describe configuration currently accepted by JobStream's CLI and process runtimes. This is an implementation reference, not a promise of a general configuration framework.

## Precedence

For settings with both CLI and environment support, explicit CLI options take precedence over `JOBSTREAM_*` environment variables, which take precedence over documented defaults. Secret file settings are environment-only. Invalid explicit settings fail startup; they are not silently replaced by defaults.

## Runtime settings

| Setting | CLI option | Environment | Default |
| --- | --- | --- | --- |
| Redis host | `--host` (before subcommand) | `JOBSTREAM_REDIS_HOST` | `localhost` |
| Redis port | `--port` (before subcommand) | `JOBSTREAM_REDIS_PORT` | `6379` |
| Redis password | none | `JOBSTREAM_REDIS_PASSWORD` | unset |
| Redis password file | none | `JOBSTREAM_REDIS_PASSWORD_FILE` | unset |
| Redis connect timeout | `--redis-connect-timeout-ms` | `JOBSTREAM_REDIS_CONNECT_TIMEOUT_MS` | `2000` ms |
| Redis command timeout | `--redis-command-timeout-ms` | `JOBSTREAM_REDIS_COMMAND_TIMEOUT_MS` | `2000` ms |
| Worker queue | `worker run --queue` | `JOBSTREAM_WORKER_QUEUE` | `default` |
| Worker concurrency | `worker run --concurrency` | `JOBSTREAM_WORKER_CONCURRENCY` | `4` |
| Worker shutdown deadline | `worker run --shutdown-timeout-ms` | `JOBSTREAM_WORKER_SHUTDOWN_TIMEOUT_MS` | `30000` ms |
| Scheduler poll interval | `scheduler --poll-interval-ms` | `JOBSTREAM_SCHEDULER_POLL_INTERVAL_MS` | `250` ms |
| Scheduler batch size | `scheduler --batch-size` | `JOBSTREAM_SCHEDULER_BATCH_SIZE` | `100` |
| API bind address | `api --bind-address` | `JOBSTREAM_API_BIND_ADDRESS` | `127.0.0.1` |
| API port | `api --api-port` | `JOBSTREAM_API_PORT` | `8080` |
| API bearer token | none | `JOBSTREAM_API_AUTH_TOKEN` or `JOBSTREAM_API_AUTH_TOKEN_FILE` | unset |

Timeouts are bounded by runtime configuration validation. Worker concurrency, scheduler batch size, and scheduler poll interval must be positive and within the implemented limits. Consult command `--help` for current option spellings.

## Secret handling

Redis password and API token values are not CLI arguments. Configure only one source for each secret: direct environment value or its `_FILE` counterpart. Password/token files must be readable and non-empty; token configuration rejects conflicting sources. Do not log or include secrets in diagnostic output. For Compose deployments, file-backed secrets are local bind mounts, not an encrypted secret manager; see [deployment instructions](../deployment/docker-compose.md).

## API binding

The API defaults to loopback `127.0.0.1:8080`. Loopback operation without authentication remains available for local development. When configured, the bearer token protects management and readiness; liveness remains unauthenticated. Non-loopback binding requires a valid token and the explicit `api --allow-remote` option. Bearer authentication does not replace a trusted TLS proxy or equivalent network controls.

## Not implemented

JobStream does not load properties or YAML files, select a Redis database, or use a general-purpose configuration framework. Worker heartbeat/lease internals and retry policy are not exposed as general runtime configuration through this interface. The API, Scheduler, and Worker are separate process commands; there is no combined `all` mode.
