# Executor System Requirements

## Purpose

Describe how application code executes persisted Job types in the production Worker runtime.

## Executor contract

`JobExecutor` has one method, `ExecutionResult execute(Job job)`. It receives the full immutable Job; use `job.id()`, `job.type()`, `job.payload()`, and `job.metadata()` to inspect it. `Payload` exposes typed optional accessors such as `getString(key)`, `getInt(key)`, `getBoolean(key)`, and `asMap()`.

Return `ExecutionResult.success()` on success. Return `ExecutionResult.failure(String)` or `ExecutionResult.failure(Throwable)` to report a failed attempt. The production Worker applies retry policy and commits a fenced durable retry or terminal failure disposition.

## Service provider discovery

Application code implements `JobExecutorProvider.executors()`, returning `JobExecutorRegistration(jobType, executor)` mappings. Package the provider in an application/plugin JAR with this service descriptor:

```text
META-INF/services/io.github.pandeyayushk.jobstream.executor.JobExecutorProvider
```

The descriptor contains the fully qualified provider class name. `WorkerProcessComposition` uses Java `ServiceLoader`, rejects missing/empty providers and duplicate job types, and does not install a placeholder executor. See [Creating executors](../guides/creating-executors.md) for a complete example and classpath commands.

Registrations may include an optional `JobTypeDefinition` with a display name, description, and ordered `JobInputField` values for the interactive submit wizard. Each field declares its payload key, label, type, required/optional setting, optional default/help text, and choices for `CHOICE`. Types are `TEXT`, `MULTILINE`, `NUMBER`, `BOOLEAN`, `CHOICE`, and `JSON`. The original two-argument registration constructor remains supported; providers without metadata continue to use raw JSON submission. The wizard prompts for raw JSON only after explicit raw/manual selection. Metadata is form guidance and must not contain secret settings.

## Concurrency and delivery

One executor instance may be invoked concurrently up to configured Worker concurrency. Implementations must be stateless or thread-safe. Worker claim fencing protects JobStream's persisted outcome from stale attempts; it cannot undo or deduplicate arbitrary external side effects. Lease expiry can cause at-least-once re-execution after an ambiguous crash. Use application idempotency keys or deduplication when duplicate effects are unsafe; exactly-once external execution is not guaranteed.

Fatal JVM errors are not converted into ordinary retry/DLQ outcomes in the claim-aware execution path. The claim remains recoverable through lease expiry if execution terminates unexpectedly.

## Operational constraints

- The repository does not include a production application-specific executor.
- `worker run` fails clearly when no valid provider is available.
- Plugins must be compiled against the runtime JobStream version and should not bundle duplicate core classes.
- Do not place secrets in plugin JARs or log Job payloads unnecessarily.
- `docker/test-executor` is a test fixture, not a production handler.
