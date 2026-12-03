# Phase 10 — Deployment & Production Hardening

**Status: technical design proposed; implementation has not started.** Phase 9 is complete. This document replaces the earlier Phase 10 proposal, whose combined `all` mode, configuration framework, and worker-drain guarantees do not match the current architecture or the intended deployment boundary.

## 1. Goals and non-goals

Phase 10 will make the existing API, Worker, and scheduler usable as separately operated processes, integrate Worker retry delays with durable scheduling, and provide a reproducible container deployment. It will add operator configuration and security controls without changing Phase 9 response contracts.

This is an operator-oriented system, not a claim of exactly-once execution. Redis coordinates durable Job state and references. A job executor can perform arbitrary external side effects; after a crash those effects cannot in general be distinguished from an uncommitted attempt. The design therefore targets recoverable, at-least-once execution after introducing explicit claims and recovery, with idempotent handlers still required for side effects that may be repeated.

Out of scope for this phase: a mandatory combined `all` process, Kubernetes/Helm/Terraform, distributed consensus, exactly-once external side effects, job cancellation, and a general-purpose configuration framework or YAML loader.

## 2. Source audit: what exists today

| Area | Implemented capability | Production gap |
|---|---|---|
| Packaging and CLI | Maven Shade produces an executable JAR whose entry point is `JobStreamCli`; Picocli has `api`, `job`, `queue`, `worker list`, and `dlq` commands. | No `worker run` or `scheduler` runtime command. `Main` remains a placeholder and is not the JAR manifest entry point. |
| Configuration | `RuntimeConfigLoader` resolves CLI overrides, then `JOBSTREAM_*` values, then defaults. It produces immutable Redis, API, Worker-settings, and scheduler-settings values. | Worker and scheduler settings are configuration only; their runtime loops are not implemented. |
| Redis ownership | `CliContext` owns one `RedisApplicationComposition` and its configured `RedisClient`, shares that client among API services, and closes it after stopping the API server. Readiness deliberately creates and closes an isolated client with the same credentials/timeouts. | No reusable process composition for Worker or scheduler runtimes yet. |
| API | `jobstream api` runs queue backfill before the listener and starts the bounded JDK HTTP server. Liveness is process-only; readiness PINGs Redis. | API has no built-in authentication; it currently allows remote binding only with explicit `--allow-remote` and warns. |
| Jobs and queue | Immutable Job records are authoritative; writes use revision CAS. Queue submission and poller release atomically update the Job/indexes and priority queue. Priority is Redis ZSET ordering with FIFO ties. | Queue dequeue removes a JobId from the ready ZSET before Worker persists `PROCESSING`; this is not an atomic claim. |
| Scheduler | `RedisJobScheduler` atomically updates a Job's `scheduledAt`, delayed ZSET, and target Hash. `RedisSchedulerPoller.pollOnce(batchSize)` releases eligible PENDING/RETRYING jobs atomically per Job and uses a persistent rotating cursor. | No long-running scheduler loop or production lifecycle exists. |
| Worker | `Worker` has bounded processing concurrency, registration, heartbeat, retry policy, graceful stop timeout, and explicit metrics injection. | No production executor registry/composition. A dequeued JobId can be lost on abrupt process exit; a PROCESSING Job has no claim lease/recovery protocol. |
| Retry and DLQ | Retry policy/backoff, process-local retry timer, atomic DLQ move/requeue, and retry metadata exist. | Current retry path saves FAILED, then RETRYING, then separately schedules an in-memory timer. Neither the timer nor these multi-operation windows are restart-safe. |
| Metrics | Five process-local counters and Redis-backed API gauges. | Counters are process-local; API cannot aggregate Worker process counters. |

The executable manifest points to `io.github.pandeyayushk.jobstream.cli.JobStreamCli`. Do not replace it with a new mode dispatcher as part of this design. Preserve the existing `jobstream worker list` inspection command and add the runtime as `jobstream worker run`; add `jobstream scheduler` as a separate command. The Worker `run` command must not replace or change the existing inspection behavior.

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

The intended process composition remains one immutable runtime configuration and one explicit composition root per process. Step 1 implements this boundary for the existing API command through `CliContext` and `RedisApplicationComposition`: the context owns one application client; repositories, queues and registries borrow it. Closing the context first closes its API server, then closes the owned client exactly once. API readiness continues to use a separate short-lived client built from the same credentials and timeout values. The Worker runtime is planned as `jobstream worker run`, while `jobstream worker list` continues to inspect registered Workers without starting or stopping them; no Worker or scheduler composition is created in this step.

Composition startup is ordered: parse CLI options and load/validate configuration; create the Redis client with configured connect and command timeouts; perform a Redis PING; construct process dependencies; run API legacy queue backfill; then start the API server. Any failed stage closes created resources in reverse order and preserves the startup error, attaching cleanup failures as suppressed exceptions. The shared Redis client is not closed by borrowed services. API shutdown stops the HTTP server before closing the client. Do not log passwords, Redis URLs containing credentials, payloads, or raw internal exceptions.

Failure isolation follows process boundaries: an API crash does not stop workers; a scheduler crash does not stop ready-queue consumption; one Worker process crash does not stop other replicas. Redis remains the shared availability boundary. A process-local metrics snapshot covers only the process holding it. No API value should be described as cluster-wide.

### Health and readiness

The API keeps the implemented contract: `/health/live` proves only that the HTTP process answers and must not call Redis; `/health/ready` performs an authenticated Redis PING and returns 503 when Redis cannot be reached. Redis outage must not terminate the HTTP listener. Worker and scheduler liveness is process supervision plus Redis worker heartbeat for Workers; the current HTTP health endpoints do not report scheduler/Worker health. If container health checks are added for Worker/scheduler, distinguish a process-alive check from Redis readiness and from proof that polling/execution is making progress.

## 4. Scheduler runtime

The scheduler command composes one `RedisJobScheduler`/`RedisSchedulerPoller` over its owned application client and repeatedly calls `pollOnce(batchSize)`. The first implementation should use a configurable fixed delay between completed polls, not a busy loop. Proposed initial defaults are a 250 ms poll interval and batch size 100; make both operator-configurable and validate positive values. These are starting defaults to benchmark, not throughput guarantees.

Use a single-threaded loop per scheduler process. A poll failure is logged as a sanitized operation/error category, increments an error log/health signal, and is retried after the normal interval with bounded exponential delay and jitter; do not spin or exit on transient Redis errors. Configuration/programming errors should fail startup rather than be retried forever. Shutdown stops scheduling new polls, waits for the current bounded poll call to return, and closes the owned Redis client. Bound the Redis command/connect timeout so shutdown does not wait indefinitely on a network call.

Restart recovery needs no new delayed-scheduling data structure: the delayed ZSET, targets Hash, authoritative Job, and persistent rotating cursor already survive process restarts in Redis. The scheduler runtime also owns expired Worker claim recovery, using a bounded claim batch alongside due-job polling. For each expired candidate, one Redis script validates that the claim still exists, remains expired, and still matches the Job's current claim token before invalidating that token and restoring the Job to its source queue. Use Redis server `TIME` inside claim/renew/recovery scripts where practical so lease comparisons use one clock authority; do not compare client wall clocks from different hosts. Multiple schedulers may advance the shared due-job cursor and claim-recovery cursor atomically, while per-Job scripts revalidate candidates and fencing prevents stale release/recovery. A Job can be recovered only once per claim token. These operations are atomic per Job, not across a whole batch. One scheduler replica is the initial operational default; concurrent pollers are designed to avoid duplicate release/recovery but still require contention/fairness load tests. If all scheduler instances are unavailable, expired claims remain recorded and unrecovered; Workers must not independently reclaim them. Recovery resumes when a scheduler returns, so affected work waits, but ownership remains unambiguous.

Claim recovery must be bounded independently from delayed-job release, with a configured maximum number of expired-claim candidates examined per poll cycle. Malformed or inconsistent claim/Job pairs are deferred for repair rather than blindly requeued. Candidate selection must rotate so one persistent malformed claim cannot starve later expired claims.

### Legacy upgrade and reconciliation

The current destructive dequeue format cannot be safely mixed with claim-aware Workers. Stop all old Worker processes before enabling the new claim protocol or running reconciliation. Confirm old Workers have exited and their heartbeat registrations have expired or been removed. Keep API and scheduler processes stopped only if the reconciliation procedure requires exclusive writes; never run old and new Worker dequeue protocols concurrently.

Before new Workers start, perform an audited, bounded reconciliation of authoritative Jobs, existing priority queues, and any new claim records:

- **`PROCESSING` without a claim record:** do not automatically retry. The Job may have external work in progress or completed outside Redis. Mark it as ambiguous for operator review; require a documented operator decision to return it to a queue or move it to DLQ.
- **`QUEUED` without queue membership:** recover only when persisted scheduling/claim/queue metadata unambiguously names its destination. Reinsert idempotently using the atomic queue helper. If the destination cannot be established, do not guess.
- **Job without persisted queue identity:** the existing Job schema does not carry a queue name. Resolve identity from a queue membership reference, existing scheduler target, or a verified claim record. If no authoritative reference exists, leave the Job unchanged and require operator intervention.
- **Multiple, contradictory, malformed, or stale references:** preserve the Job and evidence, report the JobId and reference categories without payload/secrets, and require explicit repair. Never mark reconciliation complete while unresolved candidates are hidden.

The reconciliation tool/runbook must be idempotent, use cursor/batch processing, avoid `KEYS`/`FLUSHDB`, report counts and unresolved IDs safely, and produce a dry-run plan before mutation. Do not claim it can recover a missing queue destination or infer whether arbitrary external side effects occurred.

## 5. Durable retry: required atomic boundary

### Current behavior and crash windows

Today Worker persists `PROCESSING -> FAILED`, increments `jobs_failed_total`, evaluates the policy, persists `FAILED -> RETRYING` with retry metadata, increments `jobs_retried_total`, and calls a Worker-local scheduled executor. On timer completion it separately persists `RETRYING -> QUEUED` and enqueues. The current state is therefore:

```text
PROCESSING --save--> FAILED --save--> RETRYING --local timer--> QUEUED + queue member
```

Crashes can leave PROCESSING before failure persistence; FAILED before retry decision/DLQ handling; RETRYING with no timer; or QUEUED after status save but before enqueue. The current scheduler can make a successfully registered RETRYING Job durable, but calling `save(RETRYING)` and then `schedule()` still leaves a crash window between those operations. The unique JobId scheduler member prevents duplicate index entries, but does not fix this missing-registration window or identify an execution attempt.

### Proposed operation

Do not implement durable retry as two calls (`repository.save(RETRYING)` then `scheduler.schedule`). Add a Redis-native atomic failure disposition operation after Worker has a valid claim. Java evaluates retry policy and computes a bounded due Instant; a Lua operation then compares the authoritative current revision and claim/fencing token and performs exactly one disposition:

* **Retry allowed:** persist retry count, last failure diagnostics, `RETRYING`, `scheduledAt`, and next revision; update status indexes; insert/update JobId in `jobstream:schedule:delayed` and the destination derived from the token-verified claim record in `jobstream:schedule:targets`. Read priority from the authoritative Job record when the script builds any ready-queue entry; do not add queue name to Job.
* **Retry exhausted/non-retryable:** persist final failure diagnostics and `DEAD`, increment revision, update status indexes, and push the JobId to `jobstream:queue:dead-letter`.

All involved Redis key types and current claim/state/revision must be validated before the first mutation. This is a new atomic operation because current `RedisJobScheduler.schedule` only atomically updates a pre-existing PENDING/RETRYING Job and its scheduler indexes; current DLQ move expects a separately persisted FAILED snapshot. Keep JobId-only indexes and current priority queue representation. Preserve the original Job priority and destination queue. An atomic single-attempt disposition avoids duplicate retry registration and the FAILED/RETRYING/DLQ multi-write gaps after policy evaluation.

The failure count metric should be recorded only after the disposition script succeeds. On the retry branch, record both failed-attempt and retry-decision counters once; on terminal disposition record failed and DLQ-moved counters once. These remain best-effort process-local metrics and can undercount on process death after Redis commit but before increment. Do not count retries as submissions.

### Required claim prerequisite and delivery guarantee

The atomic retry script cannot help if a process dies while a Job is PROCESSING without an observable lease. Before production Worker rollout, introduce an atomic claim/lease protocol. A claim must tie a Job to a worker and unique attempt/fencing token, and must atomically ensure queue removal and QUEUED-to-PROCESSING state/claim registration (or an equally sound reclaimable design). Lease renewal must prove current ownership; stale workers must be unable to commit outcomes after their token has expired/replaced. Recovery scans must be bounded and requeue expired claims safely.

Recovery can cause a Job to execute again if a previous executor performed an external side effect and died before recording success. The system cannot provide exactly-once external effects for arbitrary executors. Document at-least-once execution after lease expiry, require idempotency keys/handler idempotence for non-repeatable effects, and fence Redis outcome writes by attempt token. Lease duration, renewal cadence, clock assumptions, and behavior for long pauses must be load/fault tested. A worker shutdown is not cancellation; timeout/interrupt is advisory for executor code.

## 6. Worker runtime and lifecycle

Add the runtime command `jobstream worker run` under the existing `worker` Picocli command. Preserve `jobstream worker list` unchanged. Implement the runtime only after claim/recovery semantics are specified and implemented. A process starts one or more Worker instances with:

- Explicit queue selection (one named queue per Worker instance initially; multiple queue names require a documented fair polling algorithm).
- Validated concurrency, bounded to a configured maximum to avoid unbounded threads or Redis operations.
- A stable operator-provided worker name combined with a fresh process/instance ID; never reuse a lease token across restart.
- Existing worker registration and TTL heartbeat, extended only as needed to identify attempt leases and process health.
- An explicit `ExecutorRegistry` composition. Because no application job types/executor implementations are currently bundled, startup must fail clearly when no configured executors exist; do not pretend a generic handler can execute arbitrary Payloads.

Shutdown uses one global deadline computed once when shutdown begins, not a fresh timeout for each task or executor. First stop new claims. Let all in-flight claimed work drain until that deadline while keeping Redis open for outcome settlement and lease release/renewal attempts. When the deadline expires, request cooperative interruption from remaining executor work. Never claim arbitrary executor code can be forcibly terminated; code that ignores interruption can outlive the deadline. Do not falsely release its claim: let the lease expire and let scheduler recovery requeue it after fencing invalidates the old token. Close Redis only after settlement attempts have stopped or the global deadline and bounded cleanup policy have completed. The container stop grace must exceed the Worker global drain deadline plus a small cleanup margin; an OS kill can still bypass hooks.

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

The following configuration and lifecycle foundation is implemented. The keys listed here are the actual names; the authentication token and logging-level rows above remain future design items and are not loaded by this step.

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
| Worker queue | `--worker-queue` | `JOBSTREAM_WORKER_QUEUE` | `default` | Nonblank |
| Worker concurrency | `--worker-concurrency` | `JOBSTREAM_WORKER_CONCURRENCY` | `4` | 1–256 |
| Worker shutdown timeout | `--worker-shutdown-timeout-ms` | `JOBSTREAM_WORKER_SHUTDOWN_TIMEOUT_MS` | `30000` ms | 1 ms–10 min |
| Scheduler poll interval | `--scheduler-poll-interval-ms` | `JOBSTREAM_SCHEDULER_POLL_INTERVAL_MS` | `250` ms | 1 ms–5 min |
| Scheduler batch size | `--scheduler-batch-size` | `JOBSTREAM_SCHEDULER_BATCH_SIZE` | `100` | 1–10000 |

For non-secret settings, precedence is explicit CLI option, then environment value, then the documented default. A supplied but invalid value fails validation; it is never silently replaced by a lower-precedence value. Passwords are intentionally excluded from CLI options: configure exactly one of the password environment variable or file key. Password files are UTF-8; one final line ending is removed, but other whitespace is preserved. Empty/unreadable files fail startup. Configuration representations redact the password and validation messages do not echo configured values.

The API client is created by `JedisRedisClientFactory` using the configured credentials, connection timeout and socket/command timeout; `RedisApplicationComposition` performs PING before exposing the client and owns its idempotent close. `RedisReadinessCheck` constructs a separate short-lived client from the same `RedisConfig`, including password and timeouts. Worker and scheduler values are validated and available in `RuntimeConfig`, but this step starts neither runtime.

API authentication configuration should remain separate from Redis authentication. Worker selection and poller settings do not belong in `ApiConfig`. Do not put retry policy per-job values in global config where persisted Job fields already own retry count/max retries.

## 8. API security and remote access

Phase 9 binds to loopback by default and warns on explicit remote binding, but has no authentication. Phase 10 should add API authentication before recommending remote listener exposure. Preferred initial mechanism: bearer token authentication on all management routes, constant-time token comparison, secret provided by environment/file, no token in URLs, and uniform sanitized 401/403 responses. Keep `/health/live` unauthenticated for local/container liveness; decide whether readiness is private-network-only or separately accessible. Rate limiting is not claimed unless implemented.

Do not claim bearer-token handling alone makes public exposure safe. TLS should terminate at a trusted reverse proxy or ingress; restrict network access to that proxy, apply request size limits already present, redact authorization headers, and use private Redis networking plus Redis ACL/authentication. Compose secrets should be mounted as files where supported rather than embedded in committed YAML. Container processes run as non-root, expose only the API port, and do not publish Redis outside the compose network by default. Use Redis persistence with an explicit volume and backup/restore instructions; persistence settings and RPO/RTO remain deployment decisions, not guarantees of the JobStream application.

## 9. Deployment topology proposal

Docker Compose should define:

- `redis`: pinned Redis image, private bridge network, persistent named volume, authenticated access/ACL, health check using Redis PING, no public host port by default.
- `api`: JobStream image, `jobstream api`, loopback or proxy-facing bind according to deployment, depends on Redis readiness for startup, HTTP liveness/readiness checks, non-root user, restart-on-failure.
- `scheduler`: same image, `jobstream scheduler`, no published port, private Redis network, restart-on-failure, bounded shutdown grace. One replica initially; multiple are supported by atomic release/recovery but need operational load validation.
- `worker`: same image, `jobstream worker run`, no published port, one or more replicas, explicit queue/concurrency/executor config, private Redis network, restart-on-failure and a stop grace period longer than the single global Worker shutdown deadline plus cleanup margin. Keep `jobstream worker list` available as an inspection command.

Build with a multi-stage Java 21 build/runtime image and consume the existing shaded executable JAR; do not add a second packaging system or change the JAR entry point without evidence. Pin image tags (and optionally digests), run as a non-root UID, avoid copying `.git`, secrets, local config, and `target` into the context, and document image update/rollback. `depends_on` readiness helps initial startup only; each process must handle Redis reconnect/failure at runtime.

Redis health is a real dependency check. API health can use its existing routes. Worker/scheduler checks must be labeled accurately: process liveness is not proof of lease progress or poll success. If no safe application-level probe exists, use process liveness plus external logs/monitoring rather than a misleading green functional health check.

## 10. Failure-mode analysis

| Scenario | Current behavior | Target behavior / required work |
|---|---|---|
| Redis unavailable while API runs | Listener stays alive; readiness returns 503; management/gauge operations return sanitized errors. | Preserve. Reconnect on subsequent requests; never terminate listener due to one Redis failure. |
| Redis unavailable while Worker executes | Executor may continue; completion/failure writes can fail and Worker catches runtime errors. Job may remain PROCESSING. | Isolate executor from Redis outage, do not falsely acknowledge; retain/recover claim after lease expiry. External side effect may repeat. |
| Worker crashes after claiming/dequeue | Current queue pop is destructive and no lease exists; item may be lost while record is QUEUED or stuck PROCESSING. | Atomic claim plus lease/reaper; token-fenced completion. At-least-once after lease expiration. |
| Worker crashes while recording retry | Current FAILED/RETRYING and local timer steps can strand state. | Atomic failure disposition writes RETRYING + scheduler indexes, or DEAD + DLQ, under revision and claim token. Crash before script leaves claim to expire/recover. |
| Scheduler crashes while polling | Current per-Job Lua release commits completely or leaves indexes; cursor and delayed indexes persist. | Restart same poll loop from Redis; candidates are rediscovered, duplicate release guarded. |
| Two scheduler instances run | Shared cursor and atomic per-Job release prevent duplicate release; each batch is not atomic. | Supported; monitor contention, allow configured replica count, test repeated concurrent poll cycles. |
| API restarts while Workers run | API process closes its resources; Redis jobs/workers persist; API process-local counters reset. | Preserve independent process lifecycle; repeat queue backfill before listen; metrics remain local/reset. |
| Redis restarts and recovers | Redis durability depends on external persistence configuration; clients may fail during outage. | Reconnect within bounded timeout; recovery guarantees depend on Redis persistence/RPO. Document AOF/RDB and backup choices; no data guarantee beyond configured Redis durability. |
| Job exhausts retries | Worker persists FAILED and moves to DLQ through separate operations; crash between them can leave FAILED. | Atomic terminal disposition to DEAD + DLQ reference; counters best effort after commit. |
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
| 1 | Runtime configuration and composition | Immutable validated config, secret-safe env/file loading, per-process ownership, partial-init cleanup; existing CLI/API tests remain green. |
| 2 | Scheduler process runtime | New scheduler command; bounded poll loop, retry/backoff on dependency failures, shutdown and restart tests; no new scheduler data structures. |
| 3 | Worker claim, lease, and recovery | Atomic claim/state/index protocol, unique fencing tokens bound to source queue identity, bounded lease renewal, and bounded expired-claim recovery owned by the scheduler runtime; reconciliation stops old Workers first and reports ambiguous records for operator repair. Includes concurrency/crash tests and the at-least-once contract. This is a prerequisite for production Worker runtime. |
| 4 | Durable retry and terminal failure | One Redis atomic disposition for retry+schedule or DEAD+DLQ, revision/claim checks, retry policy/max-attempt tests and deterministic crash-boundary tests. |
| 5 | Worker process runtime | New worker command, executor composition, selected queue/concurrency, heartbeat, signal shutdown, drain timeout, multi-process and lease-expiry tests. |
| 6 | CLI priority and delayed submission | Priority uses existing atomic submission path; delayed new-job creation uses an atomic create-and-schedule operation, not save-then-schedule; validate flags and preserve current commands. |
| 7 | API authentication and remote hardening | Auth contract, token secret source, route coverage, constant-time compare, safe 401/403, proxy/TLS guidance, unauthenticated health policy and tests. |
| 8 | Docker and Compose | Non-root multi-stage image, private Redis network/volume, API/Worker/scheduler services, health semantics, secrets, stop grace, smoke test. |
| 9 | Final integration | Failure injection, clean Java 21 build/tests, packaged CLI/API/runtime smoke tests, dependency/security review, docs and recovery procedures. |

Step 2 establishes the scheduler loop for due Jobs; Step 3 extends that scheduler runtime with bounded expired-claim recovery once claim records exist. Step 3 is intentionally ahead of Step 5, even though the initial proposal put Worker runtime first: the current destructive queue pop and unleased PROCESSING state make a production runtime unsafe to advertise. Step 4 depends on both scheduler runtime and claim fencing. Step 6's delayed submission depends on durable retry scheduling semantics but also needs an atomic first-persist path, because `RedisJobScheduler.schedule` currently requires an already persisted Job. Authentication must precede the Compose milestone that allows proxy-facing remote access.

## 12. Proposed ADRs

These are proposed, not accepted implementation decisions:

- [ADR-015: Independent API, Worker, and Scheduler Processes](../../decisions/ADR-015-independent-runtime-processes.md) — process boundaries, resource ownership, and metrics scope.
- [ADR-016: Fenced Worker Claims and Durable Retry Disposition](../../decisions/ADR-016-fenced-worker-claims-and-durable-retries.md) — at-least-once recovery and atomic retry/DLQ outcome.
- [ADR-017: Container and Management API Security Boundary](../../decisions/ADR-017-container-and-api-security.md) — loopback default, bearer auth, proxy/TLS, Redis isolation, and secret sources.

## 13. Risks and unresolved decisions

1. **Claim/lease details:** lease duration, renewal interval, token generation, per-Job versus global recovery index, and how stale claims are found must be chosen with a bounded Redis cost. Any new key layout requires a separate schema review and migration/compatibility plan.
2. **External side effects:** at-least-once recovery can repeat effects after a crash. Decide whether executor APIs should expose an idempotency key or require application-level idempotency documentation.
3. **Retry policy persistence:** `RetryPolicy` is currently code-configured, while retry counters/maxRetries are on Job. Decide whether each retry uses the Worker process's current policy or a policy/version captured at submission; changes during rolling deployment can otherwise alter backoff.
4. **DLQ atomic semantics:** the new terminal failure disposition must preserve failure diagnostics, retry counts and existing manual requeue semantics while avoiding duplicate DLQ list members on retries.
5. **Queue selection fairness:** initial one-queue-per-Worker avoids starvation policy questions; multi-queue selection needs weighted/round-robin semantics before being exposed.
6. **Executor provisioning:** the repository has no production job-type executors. Define plugin/config loading or an application module before shipping a Worker image that can only report missing executors.
7. **Authentication:** choose token rotation, multiple accepted credentials, readiness policy and proxy trust headers. Do not trust forwarded identity headers unless the listener is reachable only from the trusted proxy.
8. **Redis durability and HA:** AOF/RDB policy, backup/restore, replication/failover, ACL scope, and measurable RPO/RTO are deployment-level decisions. Redis restart alone does not imply data recovery.
9. **Jedis timeouts/pooling:** current code uses `RedisClient`; choose and test bounded connect/read behavior and whether each independent process needs a client pool under expected concurrency.
10. **Image supply chain:** choose base image patching cadence, digest pinning, SBOM/scanning and release artifact provenance.
11. **Metrics:** process-local counters reset on restart and remain separate across API and Worker replicas. A cluster-wide metrics backend is not part of this phase unless explicitly added later.

## 14. Test and operational verification strategy

- Unit tests for config precedence, defaults, invalid ranges, secret redaction and file permissions/reading behavior.
- Real Redis integration tests with unique keys for atomic claim, lease renewal, stale fencing, expired-claim recovery, retry scheduling, terminal DLQ transition, scheduler restart and multiple pollers. Never use `FLUSHDB`.
- Deterministic concurrency tests using latches/hooks rather than sleeps for CAS/crash interleavings; Clock injection for poll/backoff timing.
- Fault injection around every Redis boundary: fail before script, return CAS conflict, disconnect after request, and restart process with durable Redis state. Verify idempotent retry of ambiguous outcomes by reading authoritative Job state/token before another mutation.
- Worker tests for cooperative and interrupt-ignoring executors, shutdown deadline, queue selection, process restart, multiple replicas, and at-least-once duplicate side-effect documentation.
- API tests for authentication on every management route, health access policy, sanitized failures, remote binding opt-in and unchanged Phase 9 response contracts.
- Container tests: build non-root image, run Compose with Redis volume, verify service health semantics, submit and execute a job, exercise retry/restart, test SIGTERM with a long job, and confirm no credentials in logs/image/history.
- Release checks: JDK 21 `mvn clean verify`/package, packaged CLI/runtime help, dependency tree, `git diff --check`, image vulnerability scan, and documented restore drill. Record unavailable Docker/Redis checks explicitly rather than assuming success.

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
