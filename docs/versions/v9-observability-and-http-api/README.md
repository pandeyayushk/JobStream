# Phase 9 — Observability & HTTP API

**Status: Phase 9 implementation complete.** The executable JAR includes an `api` subcommand, Redis-backed management routes, startup queue backfill, and JSON metrics. Phase 10 deployment/runtime work and the explicitly deferred Phase 8 integrations remain future work.

## Existing capabilities and constraints

Phase 8 provides revision-aware Job persistence and submission, numeric priority queues, durable scheduling, and a bounded scheduler poller. Worker retry backoff remains in-memory and is not connected to `RedisJobScheduler`; the CLI has no priority or delayed-submission flags; and scheduler-poller production bootstrap/lifecycle management is absent. These integrations are outside Phase 9.

Existing interfaces: `JobRepository` supports lookup/save/status queries; `QueueCoordinator.submit` returns the committed queued snapshot; `JobQueue` operates on a supplied queue name but cannot enumerate names; `DeadLetterQueue` supports paginated listing and requeue; `WorkerRegistry` provides Redis-backed registration and `listActiveWorkers`; `JobScheduler` and `SchedulerPoller` provide storage and bounded release without runtime wiring.

`RedisWorkerRegistry` stores worker ID, status, and `startedAt` in a Redis Hash. A separate heartbeat key has a TTL refreshed by heartbeat calls. Listing filters records by heartbeat-key existence. No last-heartbeat timestamp or processing/idle state is stored or exposed.

## HTTP framework decision

Use Java 21's `com.sun.net.httpserver.HttpServer` (`jdk.httpserver`) for the embedded operator API. It adds no Maven dependency and works with the existing Jackson 3.3.0 `ObjectMapper`. Use a bounded executor, explicit route dispatch, shared JSON/error helpers, request-size limits, and an `AutoCloseable` lifecycle. Integration tests use the JDK `HttpClient` against an ephemeral loopback port.

Javalin 7.2.4 is actively released and requires Java 17+, so it is Java 21 compatible. Jackson 2 (`com.fasterxml.jackson`) and Jackson 3 (`tools.jackson`) are distinct and not binary compatible, but Javalin 7.2.0+ provides an optional native `JavalinJackson3` mapper. With Javalin, configure that mapper explicitly and depend on the Jackson 3 artifacts; do not use `javalin-bundle` if its Jackson 2 defaults are unwanted. Javalin's core Jackson dependencies are optional, while Jetty runtime dependencies are required. Javalin therefore can use the existing mapper generation without a custom adapter, at the cost of Jetty and the framework. Its routing, validation, and exception mapping are useful; for this small fixed route set, the JDK server still has the lower footprint and no extra dependency. Revisit if API needs grow.

Version support: Phase 9 Step 1 selected Jackson 3.3.0, published on the active 3.3 release branch. Jackson 3.1 remains the LTS branch. Javalin 7.2.4's Jackson 3 mapper is optional; any future Javalin selection must explicitly configure it and verify Maven resolution against the project's Jackson pin.

## Metrics architecture and semantics

Use process-local thread-safe `LongAdder` counters behind `JobMetrics`. In the API/CLI process, one `ProcessLocalJobMetrics` instance is shared by `QueueCoordinatorImp`, `RedisDeadLetterQueue`, and API management dependencies. `Worker` supports explicit `JobMetrics` injection, but this project does not compose a production Worker runtime. Values reset at restart and are per process, not cluster-wide or durable. A separately run Worker process has independent counters and does not contribute to the API process's `/metrics`. Its immutable snapshot exposes all five counters in deterministic order. Instrument only after the durable operation succeeds:

| Counter | Increment point | Meaning |
|---|---|---|
| `jobs_submitted_total` | `QueueCoordinator.submit` returns committed snapshot | Successful immediate submission; conflicts/failures do not count. |
| `jobs_completed_total` | Worker successfully saves `COMPLETED` | Successfully completed Jobs. |
| `jobs_failed_total` | Worker successfully saves `FAILED` after execution attempt | Failed attempts, including retryable ones; not terminally failed unique Jobs. |
| `jobs_retried_total` | Worker successfully saves `RETRYING` | Accepted retry decisions; queue requeue does not increment again. |
| `jobs_moved_to_dlq_total` | DLQ move succeeds | Successful moves; listing and requeueing out do not count. |

A retry intentionally contributes one failed attempt and one retry decision, not another submission. Metrics are best effort: process crash between job persistence and local increment can omit an event. These are not audit or billing records. Recording must be non-throwing and cannot fail job processing. Redis-backed counters would aggregate instances but add hot-path Redis coupling and still diverge from Job writes unless lifecycle scripts were expanded; hybrid counters add unnecessary duplicate semantics.

Counter infrastructure, lifecycle instrumentation, and `GET /metrics` are implemented. Its JSON response is:

```json
{
  "scope": "process",
  "counters": {
    "jobs_submitted_total": 0,
    "jobs_completed_total": 0,
    "jobs_failed_total": 0,
    "jobs_retried_total": 0,
    "jobs_moved_to_dlq_total": 0
  },
  "gauges": {
    "queue_depth_total": 0,
    "active_workers": 0,
    "queues": [
      { "name": "default", "depth": 0 }
    ]
  }
}
```

Counters come directly from `JobMetrics.snapshot().asMap()`. Queue gauges use `QueueRegistry.listQueues()` and `JobQueue.size`, sorted lexically; empty registered queues remain in the list and the DLQ is excluded. `queue_depth_total` sums the returned depths. `active_workers` is the count from `WorkerRegistry.listActiveWorkers()`, which derives activity from heartbeat presence. Any gauge failure returns sanitized 503 without partial data. Counter and gauge reads happen at different times; per-queue depths and their total are point-in-time observations, not a transactionally or globally atomic snapshot. Processing/idle gauges are unavailable. Execution and queue-wait latency are out of scope: no per-attempt timestamps or `queuedAt` exist, and `updatedAt` is overwritten at transitions. Do not infer latency from `createdAt` or `updatedAt`.

Counter recording does not need Redis. The `/metrics` gauge reads use only the existing queue registry, queue, and worker registry abstractions. No Prometheus exposition or latency measurements are provided.

## Queue discovery

`QueueRegistry` is implemented in the `queue` package by `RedisQueueRegistry`, backed by Redis Set `jobstream:queues`. Its public operations register a name idempotently and list names in lexical order. Queue names are retained after the queue empties; there is no automatic unregister operation.

All active queue insertions add the name with `SADD` inside the same Lua script that inserts the member: atomic job submission, scheduler poller release, direct enqueue/requeue, legacy List migration, and DLQ requeue into an active queue. The dead-letter List is not registered as an active queue.

`backfillExistingQueues()` scans `jobstream:priority-queue:*` keys of type ZSET and `jobstream:queue:*` keys of type List, explicitly excluding `jobstream:queue:dead-letter`. It uses cursor-based `SCAN`, never `KEYS`, and only registers keys matching the expected prefix and Redis type. Every invocation starts at cursor zero and completes both scans before returning. If interrupted, successful SADD operations remain and a later invocation safely repeats the scan; there is no premature completion marker or global lock. Multiple instances can backfill concurrently because SADD is idempotent. SCAN is not a snapshot: concurrent new insertions are registered by their insertion scripts, including queues created after their matching scan page has passed. Only existing Redis queue keys can be backfilled; a legacy queue whose data has already disappeared has no key from which to recover its name.

The production `api` command runs this repeatable backfill once before starting the HTTP server. If backfill fails, startup fails and no HTTP listener is started. This scan is for legacy queue keys; new queue names are registered atomically by insertion operations.

## Worker inspection

`GET /api/v1/workers` returns worker ID, stored `WorkerStatus`, and `startedAt` from `listActiveWorkers`. “Active” means its heartbeat key existed at lookup; expiry can race immediately after the read. The API cannot claim a worker is executing or healthy and cannot return last heartbeat time or processing/idle state without extending the registry and heartbeat writes.

## Health

- `GET /health/live`: 200 `{"status":"UP"}` if the HTTP process can respond; no Redis call.
- `GET /health/ready`: Redis `PING`; 200 `{"status":"UP","dependencies":{"redis":"UP"}}`; 503 with Redis DOWN on failure. Catch Redis errors so the server remains alive.
- No `/health` alias; liveness and readiness are intentionally distinct.

The JDK `HttpServer` lifecycle is implemented with an explicitly started `AutoCloseable` server and a bounded executor. The health routes and management routes in the API contract below are implemented. Route handlers use injected application services; management routes are only installed when those dependencies are supplied to the server.

## API contract

Success bodies are JSON. Errors use `{"error":{"code":"...","message":"..."}}`; never expose stack traces, internal exception text, Redis addresses, or credentials.

| Endpoint | Request | Response/status | Rules and dependencies |
|---|---|---|---|
| `GET /health/live` | none | 200 | Process only; Redis independent. |
| `GET /health/ready` | none | 200/503 | Redis PING. |
| `GET /metrics` | none | 200/503 | Implemented. JSON contains `scope: "process"`, the five counters from `JobMetrics.snapshot().asMap()`, `queue_depth_total`, `active_workers`, and lexically sorted queue depths. Any gauge failure returns sanitized 503 without partial metrics data. |
| `POST /api/v1/jobs` | `{ "type": string, "payload": object, "queue": string, "priority": integer? }` | 201 committed queued Job and `Location` | Implemented via `QueueCoordinator.submit`. Required nonblank type/queue and object payload with non-null top-level values; priority defaults 0 and must be an integral Java int. Unknown/internal fields are rejected. Immediate submission only; no delay/schedule field. |
| `GET /api/v1/jobs/{id}` | UUID | 200 Job / 404 | Implemented via authoritative `JobRepository.findById`; invalid UUID 400. Returns standard Job fields. |
| `GET /api/v1/queues` | none | 200 `{"queues":[{"name":"...","depth":0}]}` | Implemented using `QueueRegistry` and `JobQueue.size`; lexical order, retained empty names, DLQ excluded. Per-queue depth reads are point-in-time and not transactional. |
| `GET /api/v1/workers` | none | 200 `{"workers":[{"id":"...","status":"RUNNING","startedAt":"..."}]}` | Implemented with `WorkerRegistry.listActiveWorkers`; heartbeat presence only, and no inactive records, heartbeat timestamp, or processing state. |
| `GET /api/v1/dlq?offset=0&limit=50` | offset >= 0; limit 1..100 | 200 paginated `jobs` | Implemented with bounded `DeadLetterQueue.listDeadJobs`; Redis List order is newest move first. Offset pagination can shift under concurrent changes and is not a cursor. |
| `POST /api/v1/dlq/{id}/requeue` | `{ "queue": string }` | 200 persisted queued Job | Implemented with `DeadLetterQueue.requeue`; malformed ID/blank queue 400, missing job 404, present but non-requeueable job 409. Destination registration remains atomic in the existing Redis script. |

Common errors: malformed JSON, wrong content type, invalid field, UUID or pagination 400; unknown route/resource 404; known path wrong method 405; revision/state conflict 409; Redis unavailable 503; generic sanitized 500. JSON request bodies are streamed with the configured maximum (default 1 MiB); larger bodies return 413. Unknown request fields are rejected. The server uses a bounded executor and clean start/stop lifecycle.

Cancellation is excluded. `JobStatus` has no cancellation state, `JobQueue` cannot remove by ID, and Worker dequeue races with cancellation; CAS alone cannot coordinate these operations. Do not expose a fake cancellation endpoint.

## Security boundary

At Phase 9 completion, the API had no built-in authentication. Phase 10 Step 7 subsequently added optional bearer authentication from `JOBSTREAM_API_AUTH_TOKEN` or `JOBSTREAM_API_AUTH_TOKEN_FILE`. When a token is configured, management and readiness routes require it while liveness remains unauthenticated. Loopback with no token remains a local-development compatibility mode. Non-loopback binding now requires a token plus `--allow-remote`; remote access still needs trusted TLS termination and network restrictions and is not safe for direct public exposure. Keep Redis credentials protected and never echo them. Require JSON content type, validate paths and inputs before Redis calls, cap body size at 1 MiB, and sanitize request/error logs.

`RedisConfig` carries Redis host, port, and an optional password. The CLI reads the password from `JOBSTREAM_REDIS_PASSWORD` and passes the same config to the application Redis client and the isolated readiness PING client. Passwords are not command-line options, embedded in a Redis URL, or printed. `CliContext` owns and closes the shared application client; readiness owns and closes its temporary client.

`ApiConfig` defaults to `127.0.0.1:8080`, a 1 MiB request-body limit, 8 executor threads, and queue capacity 128. It validates address, port (including port 0 for ephemeral test binding), positive limits, and executor bounds. It contains no Redis credentials and constructing it does not start a server.

Run the packaged API with `java -jar jobstream.jar api`. `--bind-address` and `--api-port` configure the API listener. Existing root `--host` and `--port` options configure Redis before the `api` subcommand. Configure an API token through exactly one supported environment or secret-file source; never pass it in a URL or CLI argument. Non-loopback addresses require the token and explicit `--allow-remote`, and produce an operator warning. Shutdown closes the HTTP server and shared Redis client. The scheduler poller and Worker are not started by this command. Thus API counters describe only the API process; a separately launched Worker process has separate process-local counters.

The HTTP executor uses a fixed worker count and bounded queue. On saturation the caller-runs policy applies backpressure on the JDK server dispatcher instead of growing worker threads or terminating dispatch; accepting additional connections is delayed while the overflow request runs.

## Phase boundary

Phase 9 implementation is complete: Jackson 3.3.0 and API configuration/error foundation; JDK HTTP server lifecycle and health routes; packaged-JAR `api` command with authenticated Redis configuration, startup queue backfill, and loopback default; queue registry and atomic registration; process-local counters; management endpoints; and JSON `/metrics` with Redis-backed gauges. Later Phase 10 Steps 3–7 added fenced Worker claims, scheduler recovery/runtime, production Worker runtime, CLI priority/delayed submission, and optional API bearer authentication. Remaining deployment/hardening work includes containers, in-process TLS, rate limiting, cancellation, latency metrics, Prometheus exposition, durable cluster-wide counters, and richer Worker inspection.

## Implementation sequence

1. **Complete:** Upgrade and pin supported Jackson 3.3.0; verify compatibility with existing serialized Job records and tests.
2. **Complete:** Add immutable `ApiConfig` defaults and validation, stable API error codes/statuses, safe JSON error envelope, and shared Jackson codec.
3. **Complete:** Implement `QueueRegistry` Redis Set, atomic registration in every queue insertion Lua path, and idempotent cursor-based SCAN backfill.
4. **Complete:** Add process-local counters and instrument successful submit, completion, failed attempt, retry decision, and DLQ move boundaries. Enforce non-throwing metric recording.
5. **Complete:** Add JDK HTTP server, bounded executor, lifecycle, shared Jackson 3 JSON handling, safe errors, and live/ready health probes.
6. **Complete:** Add job submit/read, queue/worker inspection, and DLQ list/requeue handlers using existing services, bounded JSON input, and sanitized errors.
7. **Complete:** Add JSON metrics with process-local counters and Redis-backed gauge reads through the existing abstractions; return sanitized 503 if any gauge read fails.
8. **Complete:** Integrate the API command with shared Redis/application services, authenticated readiness, startup queue backfill, and clean shutdown.
9. **Complete:** Review dependency tree, security boundaries, documentation, HTTP behavior, and Phase 8 deferred scope; run clean JDK 21 tests and packaged-JAR smoke checks.

## References

- [JDK 21 `jdk.httpserver`](https://docs.oracle.com/en/java/javase/21/docs/api/jdk.httpserver/module-summary.html), [HttpServer API](https://docs.oracle.com/en/java/javase/21/docs/api/jdk.httpserver/com/sun/net/httpserver/HttpServer.html)
- [Javalin documentation](https://javalin.io/documentation), [release history](https://github.com/javalin/javalin/releases)
- [Jackson release support policy](https://github.com/FasterXML/jackson/wiki/Jackson-Releases)
- [Observability requirements](../../requirements/observability.md), [HTTP API requirements](../../requirements/http-api.md)
- [ADR-012](../../decisions/ADR-012-jdk-http-server.md), [ADR-013](../../decisions/ADR-013-process-local-metrics.md), [ADR-014](../../decisions/ADR-014-redis-queue-registry.md)
