# ADR-015: Independent API, Worker, and Scheduler Processes

- **Status:** Proposed for Phase 10; pending implementation review
- **Date:** 2026-11-29
- **Deciders:** JobStream maintainers

## Context

Phase 9 provides a runnable API process. Worker and scheduler domain services exist, but neither has production runtime composition. API, Worker, and scheduler have different availability, scaling, and shutdown needs. Process-local metrics are not shared across these processes.

## Decision

Run three separately managed Picocli commands: `jobstream api`, `jobstream worker`, and `jobstream scheduler`. All coordinate through Redis. Do not require a combined `all` mode. Each process has one composition root that validates its configuration, owns one application Redis client, injects collaborators, and closes resources exactly once in reverse startup order. Redis readiness for API may keep its isolated short-lived client while using the same credentials.

Keep the existing executable JAR manifest pointing to `JobStreamCli`; extend its subcommand tree. API, Worker, and scheduler counters remain process-local and are never represented as cluster-wide values.

Startup fails cleanly when Redis setup, legacy queue backfill, executor setup, or runtime validation fails. Shutdown stops new work first, applies a bounded component-specific drain, then closes Redis. A component does not own or shut down another process's lifecycle.

## Alternatives considered

- **One mandatory `all` process:** rejected because API, scheduler and Worker failure/scaling domains differ and API restart should not restart job execution.
- **Separate independently configured Redis clients per collaborator:** rejected; one process composition root owns a shared application client and injects it.
- **Change JAR entry point to `Main`:** rejected absent a concrete need; Shade already points to `JobStreamCli` and Picocli is the existing application boundary.

## Consequences

- Services can scale and restart independently, but operators must configure each process consistently.
- Redis is the shared coordination boundary and its durability/availability policy is deployment-owned.
- Metrics remain process-scoped; API `/metrics` will not include Worker counters.
- Separate commands need explicit shutdown hooks and integration tests.

## Implementation notes

Implement after review through focused composition/runtime steps. This record does not authorize implementing commands as part of Phase 10 Step 0.
