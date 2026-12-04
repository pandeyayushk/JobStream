# HTTP API Requirements

## Purpose and status

Specify the Phase 9 operator and management API. Jackson 3.3.0, the JDK `HttpServer` lifecycle, live/ready health routes, job/queue/worker/DLQ management routes, and JSON `GET /metrics` are implemented. The first version uses JDK `com.sun.net.httpserver.HttpServer` and Jackson 3 serialization, with no HTTP framework dependency. See [ADR-012](../decisions/ADR-012-jdk-http-server.md).

## Common contract

- All successful API responses use JSON and `Content-Type: application/json`.
- Errors use `{"error":{"code":"...","message":"..."}}`. Messages are sanitized; no stack traces, Redis addresses, credentials, or raw exception text.
- When bearer authentication is enabled, missing, malformed, duplicate, and incorrect credentials return the same 401 error envelope and `WWW-Authenticate: Bearer`. Authentication occurs before request-body processing and management service calls.
- Invalid request syntax/content, invalid UUID, invalid field, unsupported content type, and invalid pagination return 400.
- Missing resources return 404; distinguishable state/revision conflicts return 409; unavailable Redis returns 503; unexpected internal failures return generic 500.
- Unknown paths return 404. Known paths with unsupported methods return 405.
- Request bodies are limited to 1 MiB; requests larger than the limit return 413. Validate before repository or Redis calls.
- Bind to loopback (`127.0.0.1`) by default. With a token configured, management routes and readiness require `Authorization: Bearer <token>`; liveness remains open. For local-development compatibility, loopback with no configured token remains unauthenticated. Non-loopback startup requires both a configured token and `api --allow-remote`, and logs a warning. Bearer authentication does not make public exposure safe; use a trusted TLS proxy and restricted network paths.
- The CLI reads an optional Redis password from `JOBSTREAM_REDIS_PASSWORD`. It uses the same `RedisConfig` for the application Redis client and readiness probe; credentials are not command-line arguments or embedded in a URL.
- Use a bounded executor and explicit start/stop lifecycle. Redis outages must not terminate the HTTP process.

`ApiConfig` defaults to `127.0.0.1:8080`, a 1 MiB request-body limit, 8 executor threads, and an executor queue capacity of 128. Bind address, port, body limit, and executor bounds are configurable and validated. No enable/disable flag is defined before server bootstrap exists; constructing configuration does not start a server.

## Endpoints

| Method and path | Request | Response and status | Authentication | Backing capability and rules |
|---|---|---|---|---|
| `GET /health/live` | None | 200 `{"status":"UP"}` | Always open | Process response only; must not contact Redis. |
| `GET /health/ready` | None | 200 `{"status":"UP","dependencies":{"redis":"UP"}}`; 503 with DOWN when unavailable | Bearer when configured; tokenless loopback compatibility mode remains open | Redis `PING`; auth is checked before Redis. Catch readiness failures without stopping the server. No `/health` alias. |
| `GET /metrics` | None | 200 JSON `{"scope":"process","counters":{...},"gauges":{"queue_depth_total":0,"active_workers":0,"queues":[{"name":"default","depth":0}]}}`; 503 on gauge failure | Bearer when configured; tokenless loopback compatibility mode remains open | Implemented. Counters are `JobMetrics.snapshot().asMap()`. Queue names are lexical and depths use `QueueRegistry` plus `JobQueue.size`; total is their sum. Active count uses `WorkerRegistry.listActiveWorkers().size()`. Never return partial metrics as success. |
| `POST /api/v1/jobs` | `{ "type": string, "payload": object, "queue": string, "priority": integer? }` | 201 committed queued Job snapshot and `Location` header | Bearer when configured; tokenless loopback compatibility mode remains open | Implemented via `QueueCoordinator.submit`. Type/queue required and nonblank; payload must be a JSON object with non-null top-level values; priority defaults to 0 and must be an integral Java `int`. Unknown fields are rejected, including client-supplied identity, status, revision, metadata, or scheduling data. No delay/scheduled field. |
| `GET /api/v1/jobs/{id}` | UUID path segment | 200 Job or 404 | Bearer when configured; tokenless loopback compatibility mode remains open | Implemented via `JobRepository.findById`; malformed UUID is 400. Returns the authoritative Job fields using the standard Job JSON property names. |
| `GET /api/v1/queues` | None | 200 `{"queues":[{"name":"...","depth":0}]}` sorted by name | Bearer when configured; tokenless loopback compatibility mode remains open | Implemented via `QueueRegistry` and `JobQueue.size`. Registry names include empty queues and exclude the DLQ. Depths are read one queue at a time and are not a transactional snapshot. Redis failure is 503. |
| `GET /api/v1/workers` | None | 200 `{"workers":[{"id":"...","status":"RUNNING","startedAt":"..."}]}` | Bearer when configured; tokenless loopback compatibility mode remains open | Implemented via `WorkerRegistry.listActiveWorkers`. Active means heartbeat key existed at lookup, not execution or health. Inactive records, heartbeat timestamps, and processing state are not returned. |
| `GET /api/v1/dlq?offset=0&limit=50` | Optional offset >= 0 and limit 1..100 | 200 `{"jobs":[...],"offset":0,"limit":50}` | Bearer when configured; tokenless loopback compatibility mode remains open | Implemented via bounded `DeadLetterQueue.listDeadJobs`. Uses the DLQ List's current order (newest move first); offset pagination is not a stable cursor and concurrent DLQ changes can shift pages. Invalid or repeated pagination parameters are 400. |
| `POST /api/v1/dlq/{id}/requeue` | `{ "queue": "..." }` | 200 persisted queued Job snapshot | Bearer when configured; tokenless loopback compatibility mode remains open | Implemented via `DeadLetterQueue.requeue`; invalid ID/blank queue 400; absent job 404; a present job that cannot be requeued 409. Existing Lua operation atomically registers the destination queue and requeues the Job. |

Redis unavailability for repository, registry, queue, or DLQ calls returns 503. Malformed stored data returns a sanitized error. No `/health` alias is retained because liveness and readiness have different dependencies.

For JSON request endpoints, `Content-Type: application/json` is required. The configured body limit is enforced while streaming (default 1 MiB), including when `Content-Length` is absent or incorrect. Malformed UTF-8/JSON, empty bodies, invalid fields, non-integral/out-of-range priority, and unknown fields return the standard 400 error envelope. Oversized bodies return 413. Submission metrics are recorded only by `QueueCoordinator` after successful committed submission; requeueing from DLQ does not count as a submission or DLQ move.

The metrics response combines process-local approximate counters with read-time Redis-backed gauges. Queue sizes are read sequentially, so the per-queue values and their sum are not a transactionally consistent snapshot. Counter and gauge collection also occur at different moments. Any failure listing queues, reading a queue depth, or listing active workers returns 503 with the sanitized error envelope and no partial response. The active-worker count uses heartbeat-based active registrations and does not report processing or idle counts.

## Queue discovery

`JobQueue` supports named queue operations but not enumeration. `RedisQueueRegistry` implements `QueueRegistry` with Redis Set `jobstream:queues`. Every operation that inserts an active queue member registers its name via `SADD` in the same Lua operation. Registration is idempotent and names remain registered when depth reaches zero. `backfillExistingQueues()` cursor-scans the priority-queue prefix for ZSET keys and legacy active-queue prefix for List keys, excluding `jobstream:queue:dead-letter`. Each run starts from cursor zero; partial SADDs survive interruption and a later run safely repeats. New writes racing with SCAN register atomically. The packaged `api` command runs this backfill before starting the listener and fails startup if it cannot complete. Do not use `KEYS`; do not remove names automatically in Phase 9.

Run the packaged API as `java -jar jobstream.jar api`. Existing Redis `--host` and `--port` options precede `api`; API listener options are `--bind-address` and `--api-port`. Worker execution and scheduler polling are not started. Metrics counters are process-local; counters from a separately running Worker process are not aggregated by the API.

## Cancellation

There is no cancellation endpoint. The lifecycle has no cancellation state, `JobQueue` has no remove-by-ID operation, and dequeue races with cancellation. Safe cancellation requires lifecycle and acquisition coordination beyond this API increment.

## Explicit exclusions

- The HTTP job submission contract does not expose delayed or recurring scheduling fields. Phase 10 provides durable Worker retry disposition and a separately operated Scheduler process; these do not add delayed submission fields to the HTTP API.
- The CLI has priority and delayed-submission flags; those remain CLI-only and are not accepted by the HTTP submission contract.
- No purge/delete DLQ endpoint, queue mutation endpoint, or fake cancellation operation.
- No direct public exposure recommendation, TLS termination, rate limiting, Prometheus format, or latency claims.
