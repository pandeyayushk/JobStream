# Worker Model Requirements

Describes the production claim-aware Worker lifecycle and the older in-memory retry path retained by direct legacy Worker construction.

## 1. Acquisition and processing flow

```text
JobQueue -> JobId -> Worker -> JobRepository -> QUEUED Job
Worker -> ExecutorRegistry -> JobExecutor -> ExecutionResult -> JobRepository
```

The queue stores Job IDs only. Production Worker claims an ID atomically, validates the authoritative Job, moves it to `PROCESSING`, and records a lease/fencing token bound to the source queue. It executes through a registered `JobExecutor`; outcome persistence validates claim ownership. The executor registry is populated by ServiceLoader providers in `worker run`.

Acquisition uses `dequeueNonBlocking()`. If the queue is empty, the acquisition loop waits 50 ms and checks again. This short idle wait lets `Worker.stop()` promptly stop acquisition without leaving a thread in a Redis blocking dequeue. It does not implement retry backoff.

## 2. Retry and failure handling

The production claim-aware Worker evaluates `RetryPolicy` after execution failure. A permitted retry becomes a single fenced Redis disposition that persists `RETRYING`, diagnostics, revision/status indexes, scheduledAt, and scheduler destination indexes atomically. Worker backoff does not occupy a processing thread and survives restart after commit. Scheduler releases the due Job to its priority queue. If the disposition cannot commit, the claim remains recoverable by lease expiry.

When retry is declined or exhausted, Worker uses a token-validated terminal disposition to persist `DEAD` and DLQ membership atomically. Manual DLQ requeue returns it to `QUEUED` and resets retry count. Scheduler also performs bounded expired-claim recovery and delayed release. The legacy Worker constructor without a claim store continues to use an in-memory retry timer and is not used by production process composition.

`maxRetries` counts retries after the first execution. A maximum of two retries allows three executions total.

## 3. Identity, configuration, and concurrency

`WorkerId` is UUID-based. `WorkerInfo` contains `WorkerId`, `WorkerStatus`, and `startedAt`. Worker statuses are `STARTING`, `RUNNING`, `STOPPING`, and `STOPPED`.

`WorkerConfig` contains queue name, concurrency, heartbeat interval and TTL, claim lease/renewal intervals, and shutdown timeout. Worker has a single acquisition executor, a fixed processing executor, a semaphore limiting in-flight jobs to configured concurrency, a registry heartbeat scheduler, a distinct bounded claim-renewal scheduler, and a retry scheduler for the legacy non-claim path.

## 4. Registry and Redis resource lifecycle

`RedisWorkerRegistry` stores metadata in `jobstream:worker:<workerId>` and heartbeat liveness in the corresponding `:heartbeat` key. Heartbeats use `WATCH` with `MULTI`/`EXEC` to avoid refreshing a removed worker. Registry transactions are scoped with try-with-resources so transaction connections are released.

Redis transactions in `RedisWorkerRegistry` use try-with-resources. Job submission and DLQ operations use atomic Lua scripts. Injected `RedisClient` instances are owned and closed by their creator, not by these collaborators.

## 5. Lifecycle and shutdown

```text
STOPPED -> STARTING -> RUNNING -> STOPPING -> STOPPED
```

Shutdown marks `STOPPING`, stops new claims, and drains against one global configured deadline. Registry heartbeat continues during draining. At deadline expiry, unfinished execution receives cooperative interruption; Redis remains open until claim/settlement operations finish, and unfinished claims are left for lease recovery. Cleanup then stops both heartbeat and renewal executors and deregisters the Worker. Arbitrary executor code cannot be forcibly terminated.

## 6. Verified coverage

Worker tests cover claim renewal and fencing, durable Redis retry/DLQ dispositions, expired-claim recovery, recovery races, processing another ready Job during retry delay, manual DLQ requeue, Worker heartbeat, shutdown, and registry deregistration. Real Redis tests cover the claim and scheduler scripts.
