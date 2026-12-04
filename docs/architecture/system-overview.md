# System Overview

JobStream is a Java 21 Redis-backed distributed job queue. It includes numeric priority queues, durable delayed scheduling, fenced Worker claims and retries, an optional authenticated HTTP API, independent process runtimes, and a Docker Compose deployment. The core engine and CLI provide these capabilities; environment-specific release validation and an application-owned production executor remain outside the core. See the [deployment guide](../deployment/docker-compose.md) for operational constraints.

## Implemented subsystems

1. **Domain and payload** — immutable Jobs, lifecycle states, numeric priority, optional schedule time, retry data, and structured payload.
2. **Persistence** — authoritative serialized Job records, revision-based compare-and-set writes, and status indexes.
3. **Queue and submission** — Redis priority Sorted Sets, FIFO tie-breaking, membership protection, queue registry/backfill, and atomic submission.
4. **Scheduling** — JobId-only delayed indexes, destination routing, bounded atomic release, persistent candidate cursor, and expired-claim recovery.
5. **Worker and executor** — ServiceLoader executor providers, fenced claims and leases, concurrent execution, heartbeats, durable retry disposition, and terminal DLQ disposition.
6. **CLI** — immediate/delayed and priority submission, status/queue/DLQ inspection, `worker list`, `worker run`, `scheduler`, and `api` commands.
7. **HTTP API** — JDK `HttpServer`, health, management endpoints, and JSON metrics. Authentication and remote-binding requirements are described in [HTTP API requirements](../requirements/http-api.md).
8. **Deployment** — separate API, Scheduler, Worker and Redis Compose services. Worker is opt-in and requires an application executor plugin.

## Data and process flow

The serialized Job record is authoritative. Active queues and scheduler indexes store JobId references plus ordering or routing metadata.

### Immediate submission and execution

```text
CLI or HTTP API
  -> QueueCoordinator
  -> revision-aware atomic submission
  -> authoritative Job (QUEUED) + status indexes + priority queue reference
  -> Worker atomically claims JobId with source queue and fencing token
  -> Worker loads authoritative Job and invokes provider for its type
  -> token-validated completion, durable retry scheduling, or terminal DLQ disposition
```

### Delayed submission and release

```text
CLI delayed submit
  -> authoritative Job (PENDING) + delayed ZSET + destination Hash
  -> SchedulerPoller.pollOnce(batchSize)
  -> per-Job atomic release to destination priority queue
  -> Worker claim and execution
```

Higher numeric priority runs first. Equal priorities preserve FIFO submission order. Scheduler release uses the authoritative Job priority and does not store serialized Jobs in queue/scheduler indexes.

## Process ownership

API, Scheduler, and Worker are independent processes. Each owns one application Redis client; their repositories and services borrow it. Each process has its own process-local counters, so API metrics do not aggregate Worker counters. The API does not start Scheduler or Worker. Scheduler releases delayed/retry Jobs and performs bounded expired-claim recovery; Worker executes Jobs for its configured queue and registered types.

When started without arguments, the CLI presents a menu and can own Scheduler and multiple Worker runtimes in the background. Its guided submission catalog uses optional provider registration metadata, with raw JSON fallback when metadata is absent. This does not add application-specific Job types to the JobStream core or change direct Picocli commands.

The API binds to loopback by default. Configured bearer authentication protects management/readiness endpoints; remote bind additionally requires explicit opt-in and authentication. Production remote access requires a trusted authenticated TLS proxy or equivalent network controls. Redis must remain private.

## Delivery and recovery

Claims bind source queue identity to unique fencing tokens. Renewal and disposition validate ownership; recovery invalidates expired tokens atomically. Retries preserve priority and derive the target queue from the verified claim. This gives at-least-once execution after ambiguous crashes, not exactly-once external effects. Application executors should make side effects idempotent where needed.

## Limitations and release status

There is no production application-specific executor in this repository. A Worker requires a separately built provider plugin. Process-local metrics are not cluster-wide. Deployment validation is environment-specific; complete target-environment failure drills and vulnerability assessment before relying on a deployment. JobStream does not claim universal production readiness.
