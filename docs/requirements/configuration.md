# Configuration Requirements

## Purpose
Defines how users and operators provide operational parameters to tailor the JobStream system's behavior.

## Functional Requirements
- Redis connection parameters must be configurable (host, port, password, database).
- Worker parameters must be configurable (concurrency, heartbeat interval, queue names).
- Retry defaults must be configurable.
- Configuration must support environment variables.
- Configuration must support a properties/YAML file.
- Sensible defaults must exist for all configuration values.
- Invalid configuration must fail fast with clear error messages.

## Non-Functional Requirements
- Configuration should be centralized and easy to validate.

## Constraints
- None

## Design Questions
- Deferred: Configuration framework choice.

## Current CLI/API Runtime Configuration

The packaged `jobstream api` command uses the existing CLI Redis options `--host` and `--port` (specified before the subcommand) and `JOBSTREAM_REDIS_PASSWORD` for optional Redis authentication. The password is not accepted as a command-line argument. Both the shared application client and the isolated HTTP readiness client use the resulting `RedisConfig`.

The API bearer token is configured separately from Redis credentials using exactly one of `JOBSTREAM_API_AUTH_TOKEN` or `JOBSTREAM_API_AUTH_TOKEN_FILE`. Token values are never accepted as CLI options. The file source must name a readable regular UTF-8 file; one trailing line ending is removed, and an empty or invalid token fails configuration. Configuration stores only a fixed-length SHA-256 digest, and configuration output never includes the token. Both token sources together are rejected.

The API listener defaults to `127.0.0.1:8080`. `api --bind-address <address>` and `api --api-port <port>` configure it. Loopback without a token remains available for local-development compatibility. When configured, the token protects management and readiness endpoints; liveness remains open. Non-loopback binding is rejected unless a valid token is configured and `api --allow-remote` is supplied. Remote access also requires a trusted authenticated TLS proxy or equivalent network controls; bearer authentication alone is not a safe public-exposure boundary. Request size and executor bounds use the validated `ApiConfig` defaults.

Properties/YAML loading, database selection, and a general-purpose configuration framework are not implemented. The `api` command does not start Worker or Scheduler; those processes have their own CLI settings within the shared runtime configuration.

## Local Compose secrets

The root `compose.yaml` uses local file-backed secrets under the ignored `.secrets/` directory. `redis_password` and `redis.acl` must contain the same Redis password; `api_token` is independent. The application consumes password/token files via the existing `JOBSTREAM_REDIS_PASSWORD_FILE` and `JOBSTREAM_API_AUTH_TOKEN_FILE` settings. Compose grants each mounted file only to services that need it, but local file-backed Compose secrets are bind mounts rather than encrypted storage. Apply host filesystem ACLs and use a managed secret facility on shared or production hosts. See [Docker Compose deployment](../deployment/docker-compose.md) for PowerShell and POSIX provisioning instructions.

## Dependencies
- Core System

## Phase Ownership
- Phase 2 or later
