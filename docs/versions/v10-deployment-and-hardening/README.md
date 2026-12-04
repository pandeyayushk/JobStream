# Phase 10 — Deployment & Production Hardening

**Status: Steps 0–9 implementation and integration work committed. RELEASE GATE PARTIALLY VERIFIED.** Phase 9 is complete. This document replaces the earlier Phase 10 proposal, whose combined `all` mode and general-purpose configuration framework do not match the current architecture or intended deployment boundary. Phase 10 is not declared fully complete or production-ready.

## 1. Goals and non-goals

Phase 10 makes the existing API, Worker, and scheduler usable as separately operated processes, integrates Worker retry delays with durable scheduling, and provides a reproducible container deployment. It adds operator configuration and security controls without changing Phase 9 response contracts. Steps 0–9 implementation and integration work has been committed; release verification still has outstanding checks.

This is an operator-oriented system, not a claim of exactly-once execution. Redis coordinates durable Job state and references. A job executor can perform arbitrary external side effects; after a crash those effects cannot in general be distinguished from an uncommitted attempt. The design therefore targets recoverable, at-least-once execution after introducing explicit claims and recovery, with idempotent handlers still required for side effects that may be repeated.

Out of scope for this phase: a mandatory combined `all` process, Kubernetes/Helm/Terraform, distributed consensus, exactly-once external side effects, job cancellation, and a general-purpose configuration framework or YAML loader.

## 2. Source audit: what exists today

| Area | Implemented capability | Production gap |
|---|---|---|
| Packaging and CLI | Maven Shade produces an executable JAR whose entry point is `JobStreamCli`; Picocli has `api`, `scheduler`, `job`, `queue`, `worker list`, and `worker run` commands. | `Main` remains a placeholder and is not the JAR manifest entry point. |
| Configuration | `RuntimeConfigLoader` resolves CLI overrides, then `JOBSTREAM_*` values, then defaults; API bearer secrets are environment/file-only and represented in config by a redacted digest. | Executor registrations must be supplied by an application provider on the runtime classpath. |
| Redis ownership | API, scheduler, and Worker compositions each own one application `RedisClient`; services borrow it. API readiness retains an isolated client using the same credentials/timeouts. | Worker runtime is one queue per process; no multi-queue fairness policy exists. |
| API | `jobstream api` runs queue backfill before the listener and starts the bounded JDK HTTP server. Configured bearer authentication protects management and readiness routes; liveness remains unauthenticated. | Remote binding also requires `--allow-remote`; TLS, proxy/network restrictions, and deployment hardening remain operator responsibilities. |
| Jobs and queue | Immutable Job records are authoritative; writes use revision CAS. Queue submission and poller release atomically update Job/indexes and priority membership. Worker claim atomically removes ready membership, persists PROCESSING and records a fenced lease. | Legacy reconciliation is an operator runbook; no automatic migration command is included. |
| Scheduler | `jobstream scheduler` composes `RedisJobScheduler` and `RedisSchedulerPoller`; it performs bounded delayed release and expired-claim recovery serially, with fixed delay after successful polls and bounded exponential jittered backoff after Redis failures. | Multi-instance performance still needs operational monitoring. |
| Worker | `jobstream worker run` composes a claim-aware Worker with explicit ServiceLoader executor registrations, independent bounded heartbeat and lease-renewal executors, token-fenced outcomes, and per-process bounded concurrency. | External side effects remain at-least-once and may repeat after lease expiry; handlers must account for retries and duplicates. |
| Container deployment (Step 8) | Root `Dockerfile`, `.dockerignore`, and `compose.yaml` define a pinned Java 21 multi-stage image, isolated API/scheduler/Worker services, Redis AOF volume/ACL, file-backed secrets, health checks, and plugin classpath mount. | Local container smoke tests passed, including provider-backed Worker execution and Redis recreation persistence. Release supply-chain scanning, managed secret storage, backups, and deployment-specific validation remain operator/release work. |
| Retry and DLQ | Retry/backoff is committed atomically with RETRYING, scheduledAt, and scheduler indexes under verified claim ownership; terminal failure commits DEAD and DLQ membership atomically. | Retry policy identity/version is not persisted across rolling deployments. |
| Metrics | Five process-local counters and Redis-backed API gauges. | Counters are process-local; API cannot aggregate Worker process counters. |

### CLI priority and delayed submission (Step 6)

The existing `job submit --type <type> --payload <json> [--queue <name>]` syntax remains compatible. It now also accepts `--priority <int>` (default `0`) and `--delay-ms <long>` (default `0`). The full Java integer priority range is accepted; larger values are rejected by Picocli. Negative delays are rejected. A zero delay follows the existing atomic immediate submission path, while a positive delay creates a new `PENDING` Job and schedules it for the selected queue.

Delayed creation uses `RedisDelayedJobSubmissionStore`; it does not save a Job and then call `RedisJobScheduler.schedule`. One Lua operation checks for duplicate Job IDs and validates the Job, `PENDING` status Set, delayed Sorted Set, and destination Hash key types before writing anything. It then stores the authoritative serialized Job (including priority, full `scheduledAt`, and revision 1), adds the status index, adds the JobId to `jobstream:schedule:delayed` with an epoch-millisecond score, and writes its destination to `jobstream:schedule:targets`. The Job remains `PENDING` and is not inserted into a ready queue until the existing scheduler poller releases it atomically. The poller then uses the persisted priority and destination to preserve priority ordering and FIFO ties.

The due Instant is derived from the injected application Clock. The scheduler index stores epoch milliseconds only, so values outside Redis's exact integer score range (+/-2^53) and positive delays that truncate below one millisecond are rejected before persistence; the serialized Job retains the full Instant. Delayed and immediate successful creation each increment `jobs_submitted_total` once, after their durable operation succeeds. Rejected, duplicate, or failed creation does not increment it. No new Redis schema is introduced, and API submission fields remain unchanged.

The executable manifest points to `io.github.pandeyayushk.jobstream.cli.JobStreamCli`. The implemented commands are `jobstream api`, `jobstream scheduler`, and `jobstream worker run`; the existing `jobstream worker list` inspection command remains intact. No combined mode dispatcher is required.

## 3. Target process architecture

Run independent processes against the same Redis deployment:

```mermaid
flowchart LR
  Operator[Operator / trusted proxy] --> API[JobStream API process]
  API -->|Jobs, queues, DLQ, workers, gauges| Redis[(Redis: authoritative Jobs and coordination)]
  Scheduler[JobStream scheduler process] -->|bounded poll / atomic release| Redis
  Redis -->|priority queue JobIds| Worker[JobStream worker process or replicas]
  Worker -->|claim, execute, persist outcome| Redis
  Client[Job producers] -->|HTTP API or CLI| API
```

Commands are separate lifetimes: `jobstream api`, `jobstream worker run`, and `jobstream scheduler`. The existing `jobstream worker list` remains an inspection command. No `all` command is required or planned. A deployment may scale API replicas, Worker processes, and scheduler processes independently. The API is not responsible for executing Jobs, and scheduler polling does not execute them.

### Composition and ownership

Each process receives one immutable runtime configuration and one explicit composition root. The API uses `CliContext`; the scheduler uses `SchedulerProcessComposition`; the Worker uses `WorkerProcessComposition`. Each owns exactly one application client, and repositories, scheduler services, queues, and registries borrow their client. API readiness creates a separate short-lived client using the same credentials and timeout values. `jobstream worker list` remains an inspection command, alongside the runtime command `jobstream worker run`.

Composition startup is ordered: parse CLI options and load/validate configuration; create the Redis client with configured connect and command timeouts; perform a Redis PING; construct process dependencies; run API legacy queue backfill when in API mode; then start the process service. Startup failure closes created resources and preserves the original failure, attaching cleanup failures as suppressed exceptions. Borrowed services never close the shared Redis client. API shutdown stops the HTTP server before closing Redis. Scheduler shutdown stops future polls, lets an active bounded poll finish without interruption, and closes its owned composition afterward. Worker shutdown stops claims and drains under one global deadline. Do not log passwords, credential-bearing Redis URLs, payloads, or raw internal exceptions.

Failure isolation follows process boundaries: an API crash does not stop workers; a scheduler crash does not stop ready-queue consumption; one Worker process crash does not stop other replicas. Redis remains the shared availability boundary. A process-local metrics snapshot covers only the process holding it. No API value should be described as cluster-wide.

### Health and readiness

The API keeps the implemented contract: `/health/live` proves only that the HTTP process answers and must not call Redis; `/health/ready` performs an authenticated Redis PING and returns 503 when Redis cannot be reached. Redis outage must not terminate the HTTP listener. Worker and scheduler liveness is process supervision plus Redis worker heartbeat for Workers; the current HTTP health endpoints do not report scheduler/Worker health. If container health checks are added for Worker/scheduler, distinguish a process-alive check from Redis readiness and from proof that polling/execution is making progress.

## 4. Scheduler runtime

The implemented `jobstream scheduler` command composes one `RedisJobScheduler` and one `RedisSchedulerPoller` over its owned application client. It calls `pollOnce(batchSize)` serially and waits the configured fixed interval after each successful poll. Defaults are 250 ms and 100 Jobs; `scheduler --poll-interval-ms` and `scheduler --batch-size` override the corresponding environment/default settings. The poller's existing delayed ZSET, target Hash, authoritative Job records, and persistent rotating cursor are unchanged; per-Job release remains atomic.

If a poll failure has a `JedisException` in its cause chain, the runtime logs only the exception category and retries with equal-jitter exponential backoff. The delay ceiling doubles from the configured interval and caps at 30 seconds (or the configured interval if it is longer). A successful poll resets the backoff. Poll failures without a Redis cause are treated as unrecoverable and terminate the runtime rather than retrying indefinitely. Configuration and Redis connectivity are validated before the loop starts. The loop is single-threaded per process and never overlaps polls.

Shutdown sets a stop request and wakes an inter-poll wait. It does not interrupt a poll that may be committing Redis work. The scheduler loop runs on a daemon thread; the CLI main thread keeps normal operation alive in `awaitTermination()`. The loop closes its owned composition only after the active poll returns. The command waits for shutdown based on configured Redis timeouts and batch bounds, capped at five minutes. If that bound expires, `close()` reports the timeout and leaves Redis open rather than closing a client still in use. The shutdown hook logs the failure category and returns; because the poller thread is daemon, it cannot keep JVM shutdown alive. If the process remains alive, the composition closes when the poll naturally returns. JVM interruption during an inter-poll wait is restored on the scheduler thread and triggers cleanup.

The Step 3 implementation adds claim lease recovery to this scheduler loop after delayed-job polling. Recovery uses Redis server time and a persistent `ZSCAN` cursor to examine one lease-index page per pass, selecting no more than the configured batch size of expired claims. Redis's `COUNT` is a page-size hint, so it bounds selected candidates rather than the internal traversal cost of a scan page. A page may contain fewer due claims; later passes continue from the stored cursor, which wraps to zero at completion. Each selected claim is atomically revalidated before requeueing to its recorded source queue. The claim and lease indexes are removed only when recovery wins. Real-Redis integration tests cover bounded batches, competing recoverers, stale outcome rejection, and priority preservation.

### Legacy upgrade and reconciliation

The current destructive dequeue format cannot be safely mixed with claim-aware Workers. Stop all old Worker processes before enabling the new claim protocol or running reconciliation. Confirm old Workers have exited and their heartbeat registrations have expired or been removed. Keep API and scheduler processes stopped only if the reconciliation procedure requires exclusive writes; never run old and new Worker dequeue protocols concurrently.

Before new Workers start, perform an audited, bounded reconciliation of authoritative Jobs, existing priority queues, and any new claim records:

- **`PROCESSING` without a claim record:** do not automatically retry. The Job may have external work in progress or completed outside Redis. Mark it as ambiguous for operator review; require a documented operator decision to return it to a queue or move it to DLQ.
- **`QUEUED` without queue membership:** recover only when persisted scheduling/claim/queue metadata unambiguously names its destination. Reinsert idempotently using the atomic queue helper. If the destination cannot be established, do not guess.
- **Job without persisted queue identity:** the existing Job schema does not carry a queue name. Resolve identity from a queue membership reference, existing scheduler target, or a verified claim record. If no authoritative reference exists, leave the Job unchanged and require operator intervention.
- **Multiple, contradictory, malformed, or stale references:** preserve the Job and evidence, report the JobId and reference categories without payload/secrets, and require explicit repair. Never mark reconciliation complete while unresolved candidates are hidden.

Use this as an operator runbook; no automated reconciliation command is implemented. Review candidate sets in bounded/cursor-based reads, avoid `KEYS`/`FLUSHDB`, record unresolved IDs without payloads, and obtain an explicit dry-run repair plan before mutation. Do not claim the procedure can recover a missing queue destination or infer whether arbitrary external side effects occurred.

## 5. Durable retry: required atomic boundary

### Previous retry behavior and crash windows

Before Step 3, Worker persisted `PROCESSING -> FAILED`, persisted `FAILED -> RETRYING`, then used a Worker-local scheduled executor and later separately persisted `RETRYING -> QUEUED` and enqueued. That former sequence was:

```text
PROCESSING --save--> FAILED --save--> RETRYING --local timer--> QUEUED + queue member
```

Crashes could leave PROCESSING before failure persistence; FAILED before retry decision/DLQ handling; RETRYING with no timer; or QUEUED after status save but before enqueue. Step 3 replaces this Worker path with one token-checked retry disposition that writes RETRYING and scheduler indexes atomically.

### Implemented disposition

Durable retry is a Redis-native atomic failure disposition after Worker has a valid claim. Java evaluates retry policy and computes a due Instant; Lua compares the authoritative serialized Job snapshot, claim token and persisted revision, then commits exactly one disposition:

* **Retry allowed:** persist retry count, last failure diagnostics, `RETRYING`, `scheduledAt`, and next revision; update status indexes; insert/update JobId in `jobstream:schedule:delayed` and the destination derived from the token-verified claim record in `jobstream:schedule:targets`. Read priority from the authoritative Job record when the script builds any ready-queue entry; do not add queue name to Job.
* **Retry exhausted/non-retryable:** persist final failure diagnostics and `DEAD`, increment revision, update status indexes, and push the JobId to `jobstream:queue:dead-letter`.

All involved Redis key types and current claim/state/revision must be validated before the first mutation. This is a new atomic operation because current `RedisJobScheduler.schedule` only atomically updates a pre-existing PENDING/RETRYING Job and its scheduler indexes; current DLQ move expects a separately persisted FAILED snapshot. Keep JobId-only indexes and current priority queue representation. Preserve the original Job priority and destination queue. An atomic single-attempt disposition avoids duplicate retry registration and the FAILED/RETRYING/DLQ multi-write gaps after policy evaluation.

The failure count metric is recorded only after the disposition script succeeds. On the retry branch, Worker records both failed-attempt and retry-decision counters once; on terminal disposition it records failed and DLQ-moved counters once. These remain best-effort process-local metrics and can undercount on process death after Redis commit but before increment. Retries do not count as submissions.

### Claim lifecycle and delivery guarantee

The implemented claim/lease protocol ties a Job to its source queue, Worker and unique fencing token. It atomically removes ready membership and commits QUEUED-to-PROCESSING with claim indexes. Lease renewal and outcomes verify token and revision; scheduler recovery scans a bounded candidate batch and requeues an expired Job only after invalidating the old token.

Recovery can cause a Job to execute again if a previous executor performed an external side effect and died before recording success. The system cannot provide exactly-once external effects for arbitrary executors. Document at-least-once execution after lease expiry, require idempotency keys/handler idempotence for non-repeatable effects, and fence Redis outcome writes by attempt token. Lease duration, renewal cadence, clock assumptions, and behavior for long pauses must be load/fault tested. A worker shutdown is not cancellation; timeout/interrupt is advisory for executor code.

## 6. Worker runtime and lifecycle

Implemented command: `java -jar target/jobstream-1.0-SNAPSHOT.jar worker run`. The sibling `worker list` inspection command is unchanged. The command accepts `--queue`, `--concurrency`, and `--shutdown-timeout-ms`; each overrides the corresponding `JOBSTREAM_WORKER_*` value, which overrides the documented runtime default (`default`, `4`, and `30000` ms). Concurrency is bounded by runtime configuration. Each process currently runs one Worker on one named queue; multiple queue names and their fairness policy are not implemented.

`WorkerProcessComposition` owns the process's single application Redis client and injects borrowed Redis-backed services, a shared process-local metrics object, and `RedisJobClaimStore`. Startup validates/connectivity-checks Redis before the Worker starts and cleans up an owned client if composition fails. Worker runtime settings use the existing Worker defaults for registry heartbeat interval/TTL and claim lease/renew cadence.

Executor implementations are application-provided. `WorkerProcessComposition` loads `JobExecutorProvider` implementations using `ServiceLoader`; each provider supplies `JobExecutorRegistration` values associating a job type with an executor. Package providers in an application/plugin JAR on the runtime classpath and include `META-INF/services/io.github.pandeyayushk.jobstream.executor.JobExecutorProvider`. Maven Shade merges service descriptors. Startup rejects missing providers, empty registrations, and duplicate job types; it never installs a generic executor. `worker list` continues to inspect active Worker registrations independently.

The Worker uses separate bounded scheduled executors for registry heartbeats and claim lease renewals. The renewal pool is sized from Worker concurrency, so registry heartbeat latency cannot queue ahead of claim renewal work. Each claim renewal is cancelled when execution ends or ownership is lost. Worker counters are process-local: the API's `/metrics` reports only counters from its own process and cannot aggregate counters from Worker processes.

Shutdown uses one global deadline computed once when shutdown begins, not a fresh timeout for each pool. First stop new claims. Let in-flight claimed work drain until the deadline. At expiry, mark unfinished claims lost and request cooperative interruption of executor code; do not interrupt an in-progress Redis settlement and do not claim arbitrary executor code can be forcibly terminated. Lost claims stop renewing and are left for lease expiry and scheduler recovery. The composition keeps Redis open while a Redis claim or settlement operation is still running; if shutdown reaches its deadline first, cleanup is deferred until those Redis users finish. Worker execution and maintenance threads are daemon threads, while the CLI main thread blocks in the runtime lifetime wait. This bounded shutdown protects JVM termination if user executor code ignores interruption. The hook reports a sanitized timeout category; the OS releases process resources when the JVM exits. Normal shutdown waits for work and closes the composition once. A container stop grace should exceed the configured deadline plus cleanup margin; an OS kill can bypass hooks.

Multiple Worker processes consume the same queues through atomic Redis claims. Concurrency is per process. The worker registry heartbeat indicates registration liveness only; it is not proof that a job handler is healthy or making progress.

## 7. Configuration proposal

Keep the existing `RedisConfig` and `ApiConfig`; add narrowly scoped immutable runtime records for Worker and scheduler settings, composed by a small loader. Do not add YAML or a third-party framework in the first pass. Precedence should be explicit CLI option > `JOBSTREAM_*` environment > documented defaults; secrets may come from a dedicated secret file option/env such as `JOBSTREAM_REDIS_PASSWORD_FILE`, with validation that password and file are not ambiguously both set. Never print config records containing secret values.

| Setting | Proposed environment key | Initial default / constraint |
|---|---|---|
| Redis host | `JOBSTREAM_REDIS_HOST` | `localhost`; nonblank |
| Redis port | `JOBSTREAM_REDIS_PORT` | `6379`; 1–65535 |
| Redis password | `JOBSTREAM_REDIS_PASSWORD` or `_FILE` | unset; secret-safe source only |
| API bind | `JOBSTREAM_API_BIND_ADDRESS` | `127.0.0.1`; remote requires explicit opt-in |
| API port | `JOBSTREAM_API_PORT` | `8080`; 1–65535 in runtime |
| API auth token/secret source | `JOBSTREAM_API_AUTH_TOKEN` or `_FILE` | required only when auth enabled; never CLI arg/log |
| Worker queue(s) | `JOBSTREAM_WORKER_QUEUE` | `default`; nonblank; one per initial Worker |
| Worker concurrency | `JOBSTREAM_WORKER_CONCURRENCY` | `4`; bounded positive integer |
| Worker shutdown timeout | `JOBSTREAM_WORKER_SHUTDOWN_TIMEOUT` | `30s`; positive and bounded |
| Scheduler poll interval | `JOBSTREAM_SCHEDULER_POLL_INTERVAL` | `250ms`; positive |
| Scheduler batch size | `JOBSTREAM_SCHEDULER_BATCH_SIZE` | `100`; positive and upper bounded |
| Redis operation timeout | `JOBSTREAM_REDIS_TIMEOUT` | proposed finite default; exact value decided from Jedis behavior/load tests |
| Logging level | `JOBSTREAM_LOG_LEVEL` | existing JUL default; explicit allowlist |

### Step 1 implementation status

The table above records the original design inputs. Its proposed spellings and limits are not the runtime contract. The following table lists actual configuration; API authentication was implemented in Step 7, while logging-level configuration remains unimplemented.

| Setting | CLI option | Environment key | Default | Validation |
|---|---|---|---|---|
| Redis host | `--host` | `JOBSTREAM_REDIS_HOST` | `localhost` | Nonblank |
| Redis port | `--port` | `JOBSTREAM_REDIS_PORT` | `6379` | 1–65535 |
| Redis password | None (not accepted on command line) | `JOBSTREAM_REDIS_PASSWORD` | Unset | Nonempty if present |
| Redis password file | None | `JOBSTREAM_REDIS_PASSWORD_FILE` | Unset | Readable regular file, nonempty; only one password source may be set |
| Redis connection timeout | `--redis-connect-timeout-ms` | `JOBSTREAM_REDIS_CONNECT_TIMEOUT_MS` | `2000` ms | 1 ms–5 min |
| Redis command/socket timeout | `--redis-command-timeout-ms` | `JOBSTREAM_REDIS_COMMAND_TIMEOUT_MS` | `2000` ms | 1 ms–5 min |
| API bind address | `api --bind-address` | `JOBSTREAM_API_BIND_ADDRESS` | `127.0.0.1` | Valid address; non-loopback still requires `--allow-remote` |
| API port | `api --api-port` | `JOBSTREAM_API_PORT` | `8080` | 0–65535 (`0` supports ephemeral binding/tests) |
| API bearer token | None (never accepted on CLI) | `JOBSTREAM_API_AUTH_TOKEN` | Unset | Nonempty bearer-token syntax; mutually exclusive with token file |
| API bearer token file | None | `JOBSTREAM_API_AUTH_TOKEN_FILE` | Unset | Readable regular UTF-8 file, nonempty; one final line ending is removed |
| Worker queue | `--worker-queue` | `JOBSTREAM_WORKER_QUEUE` | `default` | Nonblank |
| Worker concurrency | `--worker-concurrency` | `JOBSTREAM_WORKER_CONCURRENCY` | `4` | 1–256 |
| Worker shutdown timeout | `worker run --shutdown-timeout-ms` | `JOBSTREAM_WORKER_SHUTDOWN_TIMEOUT_MS` | `30000` ms | 1 ms–10 min |
| Scheduler poll interval | `scheduler --poll-interval-ms` or root `--scheduler-poll-interval-ms` | `JOBSTREAM_SCHEDULER_POLL_INTERVAL_MS` | `250` ms | 1 ms–5 min |
| Scheduler batch size | `scheduler --batch-size` or root `--scheduler-batch-size` | `JOBSTREAM_SCHEDULER_BATCH_SIZE` | `100` | 1–10000 |

For non-secret settings, precedence is explicit CLI option, then environment value, then the documented default. A supplied but invalid value fails validation; it is never silently replaced by a lower-precedence value. Redis passwords and API bearer tokens are intentionally excluded from CLI options. Configure exactly one source per secret: the Redis password environment variable or file key, and separately the API token environment variable or file key. Secret files are UTF-8; one final line ending is removed, but other whitespace is preserved. Empty/unreadable files fail startup. Configuration representations redact Redis credentials and retain only a fixed-length digest for the API token.

The API, scheduler, and Worker clients are created by `JedisRedisClientFactory` using configured credentials and timeouts. `RedisApplicationComposition` performs PING before exposing the client and owns its idempotent close. `RedisReadinessCheck` constructs a separate short-lived client from the same `RedisConfig`, including password and timeouts. Worker settings are consumed by `WorkerProcessComposition` from Step 5.

API authentication configuration should remain separate from Redis authentication. Worker selection and poller settings do not belong in `ApiConfig`. Do not put retry policy per-job values in global config where persisted Job fields already own retry count/max retries.

## 8. API security and remote access

Step 7 implements one bearer token configured through exactly one of `JOBSTREAM_API_AUTH_TOKEN` or `JOBSTREAM_API_AUTH_TOKEN_FILE`. Tokens are never accepted on the command line, in URLs, or in cookies. The runtime configuration keeps a SHA-256 digest rather than the token and redacts its representation. The server requires exactly one syntactically valid `Authorization: Bearer <token>` value on management routes and readiness when a token is configured. All authentication failures return the same sanitized 401 envelope and `WWW-Authenticate: Bearer`. Liveness is always unauthenticated. For backward-compatible local development, loopback with no configured token remains unauthenticated; non-loopback startup is rejected without a configured token.

Remote binding requires both a configured token and `api --allow-remote`; startup logs a warning without secret values. This bearer check does not make unrestricted public exposure safe. TLS must terminate at a trusted reverse proxy or ingress; restrict network access to that proxy, redact Authorization headers in proxy logs, and never trust forwarded identity headers from arbitrary clients. JobStream does not implement TLS termination or rate limiting. Keep Redis on a private network and protect it with Redis ACL/authentication. Compose secrets should be mounted as files where supported rather than embedded in committed YAML. Container processes run as non-root and do not publish Redis outside the private network by default. Redis persistence, backup/restore, RPO, and RTO remain deployment decisions rather than application guarantees.

## 9. Deployment topology proposal

Docker Compose should define:

- `redis`: pinned Redis image, private bridge network, persistent named volume, authenticated access/ACL, health check using Redis PING, no public host port by default.
- `api`: JobStream image, `jobstream api`, loopback or proxy-facing bind according to deployment, depends on Redis readiness for startup, HTTP liveness/readiness checks, non-root user, restart-on-failure.
- `scheduler`: same image, `jobstream scheduler`, no published port, private Redis network, restart-on-failure, bounded shutdown grace. One replica initially; delayed release and claim recovery use atomic per-Job operations, but multi-instance fairness/load behavior still needs operational validation.
- `worker`: same image, `jobstream worker run`, no published port, one or more replicas, explicit queue/concurrency/executor config, private Redis network, restart-on-failure and a stop grace period longer than the single global Worker shutdown deadline plus cleanup margin. Keep `jobstream worker list` available as an inspection command.

Build with a multi-stage Java 21 build/runtime image and consume the existing shaded executable JAR; do not add a second packaging system or change the JAR entry point without evidence. Pin image tags (and optionally digests), run as a non-root UID, avoid copying `.git`, secrets, local config, and `target` into the context, and document image update/rollback. `depends_on` readiness helps initial startup only; each process must handle Redis reconnect/failure at runtime.

Redis health is a real dependency check. API health can use its existing routes. Worker/scheduler checks must be labeled accurately: process liveness is not proof of lease progress or poll success. If no safe application-level probe exists, use process liveness plus external logs/monitoring rather than a misleading green functional health check.

## 10. Failure-mode analysis

| Scenario | Current behavior | Target behavior / required work |
|---|---|---|
| Redis unavailable while API runs | Listener stays alive; readiness returns 503; management/gauge operations return sanitized errors. | Preserve. Reconnect on subsequent requests; never terminate listener due to one Redis failure. |
| Redis unavailable while Worker executes | Executor may continue; completion/failure writes can fail and Worker catches runtime errors. Job may remain PROCESSING. | Isolate executor from Redis outage, do not falsely acknowledge; retain/recover claim after lease expiry. External side effect may repeat. |
| Worker crashes after claim | The Job remains PROCESSING with a durable lease record. | Scheduler recovery revalidates and invalidates the expired token, then restores the Job to its recorded source queue. |
| Worker crashes while recording retry | The single disposition script either commits RETRYING + scheduler indexes or leaves the valid claim intact. | The lease expires and scheduler recovery requeues the Job if disposition did not commit. |
| Scheduler crashes while polling | Current per-Job Lua release commits completely or leaves indexes; cursor and delayed indexes persist. | Restart same poll loop from Redis; candidates are rediscovered, duplicate release guarded. |
| Two scheduler instances run | Shared cursor and atomic per-Job release prevent duplicate release; each batch is not atomic. | Supported; monitor contention, allow configured replica count, test repeated concurrent poll cycles. |
| API restarts while Workers run | API process closes its resources; Redis jobs/workers persist; API process-local counters reset. | Preserve independent process lifecycle; repeat queue backfill before listen; metrics remain local/reset. |
| Redis restarts and recovers | Redis durability depends on external persistence configuration; clients may fail during outage. | Reconnect within bounded timeout; recovery guarantees depend on Redis persistence/RPO. Document AOF/RDB and backup choices; no data guarantee beyond configured Redis durability. |
| Job exhausts retries | Fenced terminal disposition atomically writes DEAD and the DLQ reference; counters update after commit. | Preserve. |
| Container stops during execution | Worker stop stops acquisition and waits, then may interrupt; arbitrary code may ignore it. | Stop claims, bounded cooperative drain, token-fenced outcomes; expire/recover unfinished lease after forced stop. Never describe interrupt as cancellation or exactly-once. |

## 11. Implementation roadmap and dependencies

```mermaid
flowchart TD
  S1[1 Runtime config and composition] --> S2[2 Scheduler command and loop]
  S1 --> S3[3 Worker claim, lease, and recovery protocol]
  S2 --> S4[4 Atomic retry disposition]
  S3 --> S4
  S1 --> S5[5 Worker runtime and executor wiring]
  S3 --> S5
  S4 --> S5
  S1 --> S6[6 CLI priority and delayed submission]
  S4 --> S6
  S1 --> S7[7 API authentication and remote access]
  S7 --> S8[8 Docker and Compose deployment]
  S2 --> S8
  S5 --> S8
  S6 --> S8
  S8 --> S9[9 Final integration and hardening]
  S4 --> S9
```

| Step | Increment | Exit criteria |
|---|---|---|
| 0 | Architecture and requirements (this document) | Review design, proposed ADRs and risks; no code. |
| 1 | Runtime configuration and composition | **Complete.** Immutable validated config, secret-safe env/file loading, per-process ownership, partial-init cleanup; existing CLI/API tests remain green. |
| 2 | Scheduler process runtime | **Complete.** New scheduler command; bounded poll loop, retry/backoff on dependency failures, shutdown and restart tests; no new scheduler data structures. |
| 3 | Worker claim, lease, and recovery | **Complete.** Atomic claim/state/index protocol, unique fencing tokens bound to source queue identity, lease renewal, atomic retry/DLQ disposition, and bounded scheduler-owned recovery; real-Redis tests pass. Stop old Workers first and manually reconcile ambiguous legacy records; no automated migration tool is included. |
| 4 | Durable retry and terminal failure | Atomic retry/DLQ disposition is implemented and verified as part of Step 3. Retry-policy identity/versioning remains deferred. |
| 5 | Worker process runtime | **Complete.** `worker run`, ServiceLoader executor composition, selected queue/concurrency, heartbeats and isolated lease renewals, global bounded shutdown, multi-Worker claim competition and lease-expiry tests. |
| 6 | CLI priority and delayed submission | **Complete.** `--priority` and `--delay-ms` preserve existing commands; delayed Job creation atomically writes the PENDING record and scheduler indexes; immediate submission remains on the existing atomic queue path. |
| 7 | API authentication and remote hardening | **Complete.** Environment/file bearer token, constant-time digest comparison, protected management/readiness routes, public liveness, remote-binding gate, and authentication tests. TLS termination, proxy restrictions, and rate limiting are not implemented by JobStream. |
| 8 | Docker and Compose | **Complete.** Java 21 image build, Compose resolution, authenticated Redis, API auth/health, scheduler delayed release, plugin-backed Worker completion, SIGTERM shutdown, and Redis data persistence across container recreation were verified locally. This is a smoke test, not a production deployment certification. |
| 9 | Final integration | Failure injection, clean Java 21 build/tests, packaged CLI/API/runtime smoke tests, dependency/security review, docs and recovery procedures. |

Step 3 extends the scheduler runtime with bounded expired-claim recovery and changes the Redis-backed Worker path to claims. Step 3 was intentionally ahead of Step 5 so the production runtime uses the fenced protocol. Step 4's atomic disposition is included and tested with Step 3. Step 6 adds an atomic first-persist operation for CLI delayed submissions; the existing `RedisJobScheduler.schedule` remains for already persisted Jobs and retry disposition. Authentication must precede the Compose milestone that allows proxy-facing remote access.

## 12. Phase 10 ADRs

The Phase 10 decisions are:

- [ADR-015: Independent API, Worker, and Scheduler Processes](../../decisions/ADR-015-independent-runtime-processes.md) — process boundaries, resource ownership, and metrics scope.
- [ADR-016: Fenced Worker Claims and Durable Retry Disposition](../../decisions/ADR-016-fenced-worker-claims-and-durable-retries.md) — accepted and implemented in Step 3.
- [ADR-017: Container and Management API Security Boundary](../../decisions/ADR-017-container-and-api-security.md) — loopback default, bearer auth, proxy/TLS, Redis isolation, and secret sources.

## 13. Remaining operational risks and limitations

The implementation decisions below are in place; the following operational choices and limitations still require deployment-specific ownership:

1. **External side effects:** at-least-once recovery can repeat effects after a crash. Executors and their applications must make external operations idempotent where possible; JobStream does not provide exactly-once side effects.
2. **Retry policy changes:** retry policy is code-configured while retry counters and limits are persisted on Job. A rolling deployment that changes policy may change later backoff decisions.
3. **Queue selection fairness:** each Worker currently consumes its configured queue. Multi-queue weighted/round-robin selection is not implemented.
4. **Executor provisioning:** no application-specific production job-type executor is included. Operators must supply a compatible ServiceLoader plugin; the Worker fails clearly when a required provider is absent.
5. **Authentication operations:** the API accepts one bearer token. Token generation, rotation cadence, and deployment access control remain operator responsibilities; forwarded identity headers are not trusted.
6. **Redis durability and HA:** Compose enables AOF and persists `/data`, but backup/restore, replication/failover, ACL scope, and measurable RPO/RTO require deployment-specific decisions. Redis restart alone does not establish recovery from volume loss or corruption.
7. **Image supply chain:** base image tags are pinned, but digest pinning, recurring vulnerability scanning, SBOM publication, and release provenance are not automated by this repository.
8. **Metrics scope:** process-local counters reset on restart and remain separate across API and Worker processes. There is no cluster-wide metrics backend.

## 14. Verification evidence and release operations

The current Step 8 Compose files are documented in [Docker Compose deployment](../../deployment/docker-compose.md). They pin `maven:3.9.14-eclipse-temurin-21`, `eclipse-temurin:21.0.13.1_2-jre-alpine-3.23`, and `redis:8.10.3-alpine`. These version tags must be deliberately reviewed and updated; the application image packages the existing shaded JAR and mounts application executor JARs at runtime rather than embedding them.

- Unit tests for config precedence, defaults, invalid ranges, secret redaction and file permissions/reading behavior.
- Real Redis integration tests with unique keys for atomic claim, lease renewal, stale fencing, expired-claim recovery, retry scheduling, terminal DLQ transition, scheduler restart and multiple pollers. Never use `FLUSHDB`.
- Deterministic concurrency tests using latches/hooks rather than sleeps for CAS/crash interleavings; Clock injection for poll/backoff timing.
- Fault injection around every Redis boundary: fail before script, return CAS conflict, disconnect after request, and restart process with durable Redis state. Verify idempotent retry of ambiguous outcomes by reading authoritative Job state/token before another mutation.
- Worker tests for cooperative and interrupt-ignoring executors, shutdown deadline, queue selection, process restart, multiple replicas, and at-least-once duplicate side-effect documentation.
- API tests for authentication on every management route, health access policy, sanitized failures, remote binding opt-in and unchanged Phase 9 response contracts.
- Local Step 8 container smoke tests passed: non-root image, Redis volume and authenticated PING, API auth/health, delayed scheduler release, provider-backed Worker completion, SIGTERM shutdown, and Redis data persistence across recreation. This does not replace image vulnerability scanning, backup/restore drills, or validation in the target deployment environment.
- Redis-backed integration tests require `JOBSTREAM_TEST_REDIS_URI` to name a dedicated disposable loopback Redis instance on a non-default port. The accepted URI paths are empty or `/0`; only Redis database 0 is supported by the CLI integration tests. Those tests explicitly configure the CLI host and port from the same URI and use it for cleanup. Never target an existing development Redis instance.
- A restore drill must use a separately backed-up test dataset and isolated Redis volume. Never use `FLUSHDB`/`FLUSHALL` or destructive cleanup against an operator's Redis data.

### Step 9 verification record (local development environment, 2026-12-04)

**Release status: RELEASE GATE PARTIALLY VERIFIED**

The checks below were run against isolated release-gate Redis instances and the local image. They do not certify a deployment for production, establish vulnerability-free software, or complete every failure-injection scenario.

#### Final status summary

**Completed:** Steps 0–9 implementation and integration work; CLI priority and delayed submission; API bearer authentication; Docker Compose deployment; and integration/regression verification described below. The Worker requires an application-provided executor plugin; no production workload executor is bundled.

**Release verification:** Java 21.0.12.1, Maven 3.9.14, 486 Maven tests with 0 failures and 0 errors; Grype reported 33 package matches across 15 CVE IDs (0 Critical, 4 High, 17 Medium, 12 Low); the four remaining High findings are unfixed SQLite findings in the scanned database. A CycloneDX 1.7 SBOM was generated with 1,309 components. The isolated Redis backup and independent restore drill passed, as did the Worker crash-recovery and Scheduler restart drills.

**Outstanding:** authenticated Docker Scout scan; a completed current Trivy scan; Redis interruption during active Worker settlement; Redis interruption during Scheduler release; remaining vulnerability assessment; and an application-specific production executor. These gaps keep the release gate partial.

#### Build, dependency and container checks

- **Passed:** JDK 21 (`21.0.12.1`) `mvn clean test` and `mvn clean package`; each completed with 486 tests, 0 failures, 0 errors and 0 skipped. Maven was 3.9.14. Integration tests were pointed at a disposable loopback Redis on port 6381 using both `JOBSTREAM_TEST_REDIS_URI` and runtime Redis host/port settings.
- **Passed:** test support isolates integration tests to the configured loopback Redis service and deletes scanned test keys individually; no test or application path invokes `FLUSHDB` or `FLUSHALL`.
- **Passed:** `mvn dependency:tree` reported Jackson databind/core 3.3.0 and Jedis 8.0.1; no Jackson 2 databind or Javalin/Jetty dependency appeared. This dependency-tree inspection is not a vulnerability scan of Maven artifacts.
- **Passed:** packaged root help and `api --help`; Compose configuration validation; a clean multi-stage image rebuild; API, Scheduler, and Worker startup; and authenticated API smoke checks after the rebuild. API liveness returned 200 without credentials, an unauthenticated queue request returned 401, authenticated readiness returned 200, and authenticated `/metrics` returned JSON 200.
- **Passed:** the rebuilt `jobstream:local` image is Linux amd64, runs as UID/GID 10001:10001, declares no image ports, and contains Java 21.0.13.1+2-LTS on Alpine 3.23.8. Compose publishes only the API on `127.0.0.1:8080`; Redis, Scheduler, and Worker have no published host ports. Compose drops all capabilities and enables `no-new-privileges`. The runtime image contains the shaded application JAR; executor plugins are supplied by a read-only mount, and the test executor was not included in the image SBOM.
- The local image is tagged `jobstream:local`, image digest `sha256:8c3925d1259838959623148847b5bb371ea93da5fd79eab2a5cd93a5930692ff`. It was built from `maven:3.9.14-eclipse-temurin-21` (resolved base digest `sha256:98819eb3745bd2007c3f1a19b59085c1fa3929aecb7dbfa431dfcf5a4f18ce3c`) and `eclipse-temurin:21.0.13.1_2-jre-alpine-3.23` (resolved base digest `sha256:ede6cb5d82663c549e1656c160d25c63c3607085ea5a78005af81a72e6f62d0e`). Redis was `redis:8.10.3-alpine`.

#### Image scan and SBOM

- **Passed:** Syft 1.57.2 generated a CycloneDX 1.7 SBOM at the ignored local artifact `target/verification/jobstream-image-sbom.cdx.json` (SHA-256 `ADD1D1191B5DD67861877537BD97FFB9C61B2FE726B9305904136DEF4EC05E32`). It contains 1,309 components: 86 libraries, the application, the operating system, and 1,221 file components. The inventory includes OpenJDK 21.0.13.1+2-LTS, JobStream, Jackson 3.3.0, Jedis 8.0.1, and 73 Alpine APK packages. Keep this generated artifact with the local release evidence; it is not committed.
- Docker Scout 1.25.0 was attempted but its vulnerability command requires Docker account authentication; no credentials were supplied. Trivy 0.77.0's database/image scan did not finish within the available run, so its earlier OS-only output is not treated as the final patched-image result.
- **Passed with unresolved findings:** Grype 0.122.1 scanned the rebuilt image SBOM using vulnerability database built `2026-12-04T06:21:49Z`. The final scan reports 33 package matches across 15 unique vulnerability IDs: 0 Critical, 4 High, 17 Medium, 12 Low, and 0 Unknown. No remaining match has a vendor fix version in that database. All four High matches are `sqlite-libs` 3.53.4-r0 (`CVE-2026-119586`, `CVE-2026-119379`, `CVE-2026-119374`, `CVE-2026-119373`); no fixed version was available to this scan. The scan is saved at ignored `target/verification/grype-console.json`.
- The initial Grype scan found 83 package matches (1 Critical, 35 High, 32 Medium, 12 Low, 3 Unknown); 44 matches had vendor-fixed package versions and 39 had no fix version. The runtime image now pins the verified Alpine revisions `zlib=1.4-r0`, `openssl/libcrypto3/libssl3=3.5.10-r0`, `busybox/busybox-binsh/ssl_client=1.37.0-r31`, `libexpat=2.11.0-r0`, and `libfontenc=1.1.10-r0`; the patched image was rebuilt and rescanned. Remaining OS-package findings include SQLite, coreutils and GnuPG packages. No package reachability analysis was performed. Grype produced no Java dependency matches from this SBOM; this is not proof that Maven dependencies have no vulnerabilities. An authenticated Scout scan and a completed current Trivy Java scan remain outstanding.

#### Isolated Redis backup and restore

- **Passed:** an isolated Compose project used Redis 8.10.3 with the deployment's AOF-backed source configuration and a uniquely named data volume. The test dataset included completed Job `d03428b0-ef19-4f89-beef-f934215f34fe` (priority 7), queued Job `7f5a163d-45fc-4a15-950e-52a1291165fc` in `backup-queued` (priority 41), delayed PENDING Job `48864edc-2713-4eed-a400-c84f60399ede` (priority 53), and retry-history Job `c37758ec-7b0c-4c3c-8506-43f570a3c128` (priority 19, retry count 1, last error present).
- A consistent replication-based RDB snapshot was obtained with `redis-cli --rdb` through a separate temporary snapshot ACL identity. The application's default ACL correctly denied replication commands; it was not widened. The snapshot is preserved at ignored `target/release-gate/phase10-redis-backup.rdb`: 2,744 bytes, SHA-256 `49ABBDFD552EF7B95FC23018DD4DDDFD53885FEA5604E1F1E24D5565B0DB460F`. `redis-check-rdb` from Redis 8.10.3 reported “RDB looks OK!”, checksum OK, and 18 keys read.
- The snapshot was copied into a separate empty named volume and loaded by another Redis 8.10.3 instance with RDB-only recovery (`appendonly no`, snapshots disabled). Authenticated application reads confirmed the completed, queued, delayed, and retry-history Jobs. Queue membership, status indexes, delayed score/target, priority, and retry metadata were checked. This verifies this snapshot and restore path only; it does not prove recovery from arbitrary disk, host, or volume failure.
- A reproducible isolated backup command pattern is documented in [Docker Compose deployment](../../deployment/docker-compose.md). Use a separate least-privilege backup identity with replication permissions and a mounted secret; never grant those commands to the application's default Redis identity. The test project and restore volume were isolated from `jobstream-redis` and host port 6379.

#### Process-level recovery drills

- **Passed — Worker crash during execution:** test-only provider execution barrier confirmed Job `4930d4eb-6c6f-4ccf-93a9-1491362f7a67` was `PROCESSING`. The Worker container was terminated with SIGKILL. Scheduler recovery was observed about 40.6 seconds after the kill; combined elapsed time since claim creation was consistent with the 60-second lease. The authoritative Job was `QUEUED`, priority 37, retry count 0, revision 3; its claim and lease entries were absent and its `crash-queue` membership existed. Restarting a Worker on that queue executed the Job again and persisted `COMPLETED`, priority 37, retry count 0, revision 5. This demonstrates at-least-once re-execution, not exactly-once external effects.
- **Passed — Scheduler restart with a delayed Job:** Job `e0f768f2-cec1-4db4-97df-1acd0361614f` remained `PENDING` with priority 53 while the Scheduler was stopped. After Scheduler restart and due time, it became `QUEUED` at revision 2; the scheduler ZSET count was 0, its target mapping was absent, and its destination queue membership and QUEUED status index were present.
- **Passed — patched-image CLI/Worker smoke:** the packaged CLI submitted Job `6b0ee4eb-5e40-4faa-ad30-cf42fbb08a8e` to `release-gate-smoke` at priority 23. The container Worker loaded the mounted test-only ServiceLoader provider and persisted `COMPLETED` at revision 3.
- **Previously passed:** an isolated Redis outage left API liveness at 200 and authenticated readiness at 503; Redis was restarted afterward. This did not inject Redis loss during an active Worker settlement or Scheduler release.
- **Not performed:** Redis interruption during active Worker settlement, Redis interruption during Scheduler release, exhaustive process-kill injection at every persistence boundary, authenticated Docker Scout, and a completed current Trivy scan. These remain release verification gaps.

The remaining High OS-package findings and unperformed process-level Redis interruption drill prevent a full release-gate pass. Do not describe this result as Phase 10 release completion or claim the image is vulnerability-free.

## 15. Explicitly deferred beyond this design

- Kubernetes, Helm, Terraform, cloud-specific managed Redis configuration.
- Exactly-once execution or transactional coordination with arbitrary external systems.
- Built-in TLS termination; use a trusted proxy/ingress.
- Prometheus, durable counters, or cluster-wide metrics aggregation.
- Multi-queue Worker fairness until a policy is chosen.
- General plugin marketplace or dynamic remote executor loading.
- Job cancellation and forceful termination of arbitrary user code.
- YAML/properties config, hot reload, and a broad configuration framework.

## References

- [Phase 8 scheduling and priority](../v8-scheduling-and-priority/README.md)
- [Phase 9 observability and HTTP API](../v9-observability-and-http-api/README.md)
- [System overview](../../architecture/system-overview.md)
- [Project structure](../../architecture/project-structure.md)
- [Job lifecycle](../../architecture/job-lifecycle.md)
- [Configuration requirements](../../requirements/configuration.md)
- [Worker requirements](../../requirements/worker-model.md)
- [Retry and failure requirements](../../requirements/retry-and-failure.md)
- [ADR-006: Worker lifecycle](../../decisions/ADR-006-worker-lifecycle-graceful-shutdown-and-heartbeat.md)
- [ADR-008: Retry and DLQ](../../decisions/ADR-008-retry-and-failure.md)
- [ADR-010: Priority queues](../../decisions/ADR-010-numeric-priority-queue.md)
- [ADR-011: Durable scheduling](../../decisions/ADR-011-durable-job-scheduling.md)
- [ADR index](../../decisions/README.md)
