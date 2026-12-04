# ADR-015: Independent API, Worker, and Scheduler Processes

- **Status:** Accepted; API, scheduler, and Worker process compositions implemented in Phase 9 and Phase 10 Steps 1, 2, and 5
- **Date:** 2026-11-29
- **Deciders:** JobStream maintainers

## Context

Phase 9 provides a runnable API process. Phase 10 adds independent scheduler and claim-aware Worker runtimes. API, Worker, and scheduler have different availability, scaling, and shutdown needs. Process-local metrics are not shared across these processes.

## Decision

Run separately managed Picocli commands: `jobstream api`, `jobstream worker run`, and `jobstream scheduler`. Preserve the existing `jobstream worker list` inspection command; `run` is a sibling subcommand and does not replace inspection. All runtimes coordinate through Redis. Do not require a combined `all` mode. Each process has one composition root that validates its configuration, owns one application Redis client, injects collaborators, and closes resources exactly once in reverse startup order. Redis readiness for API may keep its isolated short-lived client while using the same credentials.

Keep the existing executable JAR manifest pointing to `JobStreamCli`; extend its subcommand tree. API, Worker, and scheduler counters remain process-local and are never represented as cluster-wide values.

Startup fails cleanly when Redis setup, legacy queue backfill, executor setup, or runtime validation fails. Worker shutdown computes one global deadline at signal handling, stops new claims, drains all in-flight work until that deadline, then requests cooperative interruption of remaining work. It does not restart a fresh timeout for each executor or pool. Arbitrary executor code cannot be forcibly terminated; unfinished claims are left to expire and be recovered by the scheduler. Keep Redis open while any already-started outcome/claim-settlement Redis operation is in progress, and fence off new settlement attempts for abandoned work after the deadline. A component does not own or shut down another process's lifecycle.

## Alternatives considered

- **One mandatory `all` process:** rejected because API, scheduler and Worker failure/scaling domains differ and API restart should not restart job execution.
- **Separate independently configured Redis clients per collaborator:** rejected; one process composition root owns a shared application client and injects it.
- **Change JAR entry point to `Main`:** rejected absent a concrete need; Shade already points to `JobStreamCli` and Picocli is the existing application boundary.

## Consequences

- Services can scale and restart independently, but operators must configure each process consistently.
- Redis is the shared coordination boundary and its durability/availability policy is deployment-owned.
- Metrics remain process-scoped; API `/metrics` will not include Worker counters.
- Separate commands need explicit shutdown hooks and integration tests.

## Implementation status

The `api`, `scheduler`, and `worker run` commands have independent compositions. `worker list` remains available. Worker executor implementations are discovered through `ServiceLoader` providers and must be supplied by the application on the runtime classpath; JobStream intentionally does not bundle a generic payload executor. Worker concurrency and queue selection are process-local. Worker shutdown uses one global deadline and cooperative interruption; if arbitrary executor code does not stop, its claim is left to expire for scheduler recovery. Metrics remain local to each process.

## Implementation notes

The process boundaries and commands above were delivered incrementally: API in Phase 9, scheduler in Phase 10 Step 2, and Worker runtime in Step 5. This ADR records the accepted architecture and implementation status; it does not imply that later deployment, authentication, or combined runtime work is complete.
