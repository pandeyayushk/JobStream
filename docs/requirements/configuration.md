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

The API listener defaults to `127.0.0.1:8080`. `api --bind-address <address>` and `api --api-port <port>` configure it. Non-loopback binding is rejected unless `api --allow-remote` is also supplied; remote access still requires a trusted authenticated proxy or equivalent network controls because the API has no built-in authentication. Request size and executor bounds use the validated `ApiConfig` defaults.

Properties/YAML loading, database selection, and a centralized configuration loader are not implemented. Worker and retry runtime configuration are not part of the API command because no production Worker runtime is composed.

## Dependencies
- Core System

## Phase Ownership
- Phase 2 or later
