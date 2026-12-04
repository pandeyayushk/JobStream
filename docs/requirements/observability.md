# Observability Requirements

## Purpose and status

Specify Phase 9 operational metrics and inspection. The five process-local counters, JSON `GET /metrics` endpoint, Redis-backed queue depth gauges, and active-worker gauge are implemented. Phase 10 later integrated durable claim-aware Worker retries, CLI scheduling flags, and the independent Scheduler runtime. Counters remain local to each application process.

## Counters

Counters are process-local, thread-safe, monotonic during one process lifetime, and reset at restart. They are approximate operational telemetry, not durable audit or billing records. A process crash between a durable job operation and the following counter update can omit an event. Multiple JobStream processes expose separate values; no global aggregation is promised.

| Metric | Increment condition | Semantics |
|---|---|---|
| `jobs_submitted_total` | Successful immediate `QueueCoordinator.submit` or positive-delay `QueueCoordinator.submitDelayed` returns its committed snapshot | Each successful durable creation counts once; failed/conflicted submissions do not count. Re-enqueue and delayed poller release do not count as submissions. |
| `jobs_completed_total` | Worker successfully persists `COMPLETED` | Successfully completed Jobs. |
| `jobs_failed_total` | Worker successfully persists `FAILED` after an execution attempt | Counts failed attempts, including retryable attempts; not terminally failed unique Jobs. |
| `jobs_retried_total` | Worker successfully persists `RETRYING` after choosing another attempt | Counts retry decisions once; later queue requeue does not add another retry. |
| `jobs_moved_to_dlq_total` | DLQ move operation succeeds | Listing and requeueing out of DLQ do not increment it. |

Increment only after the corresponding operation succeeds. Process-local counter recording must not throw or cause job processing to fail. Counter updates are not atomic with existing Job persistence. Retries intentionally add one failed attempt and one retry decision; queue requeue is not another retry.

## Gauges

- Per-queue and total ready queue depth, read via `JobQueue.size` for names in `QueueRegistry`.
- Active worker registrations, read via `WorkerRegistry.listActiveWorkers`.
- Processing/idle worker counts are unavailable and must not be reported.

`GET /metrics` returns one complete JSON snapshot using this contract:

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

The counter object is the current `JobMetrics.snapshot().asMap()` value. The queue list comes from `QueueRegistry.listQueues()`, sorted lexically, and each depth comes from `JobQueue.size`; registered empty queues appear with depth zero and the DLQ is not included. `queue_depth_total` is the sum of those values. `active_workers` is the size of `WorkerRegistry.listActiveWorkers()`, which already filters by heartbeat presence; stored-but-inactive workers are not counted. All values are JSON numbers.

Counters and gauges are observed at different times. Each queue depth is a point-in-time read, and the total is not a transactional snapshot across queues. The response is not a globally atomic system snapshot. If registry listing, any queue depth read, or active worker listing fails, return 503 with the standard sanitized error envelope and no partial metrics body. Counter recording remains independent of Redis. No processing/idle worker counts, heartbeat timestamps, latency metrics, or Prometheus exposition are included.

## Latency

Execution latency and queue waiting latency are out of scope. The Job record has no durable per-attempt start/completion timestamps and no `queuedAt`; `updatedAt` is overwritten at later lifecycle transitions. `createdAt` and current `updatedAt` cannot yield accurate execution or queue-wait measurements. Add explicit event timestamps before introducing these metrics.

## Storage and consistency

Use process-local `LongAdder` counters exposed through `JobMetrics`; snapshots are immutable and provide the five stable metric names in deterministic order. Do not write Redis on hot job lifecycle paths in Phase 9. Local counters are thread-safe but snapshots across several counters are not a single consistent point in time. Redis-backed counters could aggregate across processes but couple processing to Redis writes and can still diverge from Job commits unless every lifecycle script is expanded. A hybrid adds duplicate semantics without a current requirement and is not selected. Counter and metrics-endpoint implementations are complete; only the Redis queue and worker gauge reads access Redis, through existing application abstractions.

Counter values reset at process restart and are per instance. A crash between durable operation and local increment can omit an event; this is accepted for best-effort telemetry. Metrics failures never cause submission, execution, retry, or DLQ handling to fail. Redis gauge failures surface only to the API caller as 503.

## Worker inspection

Worker listing may return ID, stored status, `startedAt`, and active registration as inferred from heartbeat-key TTL. It cannot return last-heartbeat timestamp or processing state because the current registry does not store those values. Stale heartbeat records are excluded by `listActiveWorkers`, subject to normal expiry races.

## Phase boundary

At the Phase 9 boundary, Worker retry integration, CLI scheduling flags, and scheduler process bootstrap were deferred. Phase 10 later implemented durable claim-aware retry, the CLI priority/delay flags, and the independent Scheduler runtime. Prometheus exposition, durable cluster-wide counters, latency metrics, and richer worker state remain deferred.
