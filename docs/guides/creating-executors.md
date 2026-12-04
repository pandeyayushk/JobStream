# Creating executor plugins

JobStream deliberately does not ship a production application executor. An application supplies handlers for its own persisted Job types through Java's `ServiceLoader`.

## Executor contract

Implement `JobExecutor`:

```java
package example;

import io.github.pandeyayushk.jobstream.executor.ExecutionResult;
import io.github.pandeyayushk.jobstream.executor.JobExecutor;
import io.github.pandeyayushk.jobstream.job.Job;

public final class ExampleTaskExecutor implements JobExecutor {
    @Override
    public ExecutionResult execute(Job job) {
        String message = job.payload().getString("message").orElse("");
        // Perform the application-specific operation here.
        return ExecutionResult.success();
    }
}
```

`JobExecutor.execute(Job)` returns `ExecutionResult.success()` or a failure result. Inspect the repository's `Payload` API when reading typed fields; the exact accessor varies with payload structure. The Worker routes by `job.type()` and supplies the full immutable `Job`.

Executor instances may be invoked concurrently up to Worker concurrency. Keep handlers stateless or synchronize shared state appropriately. External effects may repeat after a crash, lease expiry, or ambiguous settlement, so use idempotency keys or application-level deduplication where duplicate effects matter. The system provides at-least-once execution semantics, not exactly-once external effects.

Return a success result only after the operation is complete. Return `ExecutionResult.failure(...)` for an ordinary failed attempt; the Worker applies its retry policy and durably schedules another attempt or moves a terminal failure to the DLQ. A Scheduler must be running to release due retries. Do not turn fatal JVM errors into normal Job failures. JobStream fencing protects persisted Job state, but it cannot roll back an external side effect.

## Provider and service descriptor

Create a `JobExecutorProvider` returning explicit `JobExecutorRegistration` mappings:

```java
package example;

import io.github.pandeyayushk.jobstream.executor.JobExecutorProvider;
import io.github.pandeyayushk.jobstream.executor.JobExecutorRegistration;
import io.github.pandeyayushk.jobstream.executor.JobInputField;
import io.github.pandeyayushk.jobstream.executor.JobInputType;
import io.github.pandeyayushk.jobstream.executor.JobTypeDefinition;
import java.util.Collection;
import java.util.List;

public final class ExampleExecutorProvider implements JobExecutorProvider {
    @Override
    public Collection<JobExecutorRegistration> executors() {
        return List.of(new JobExecutorRegistration("example-task", new ExampleTaskExecutor(),
                new JobTypeDefinition("example-task", "Example task", "Processes an example message", List.of(
                        new JobInputField("message", "Message", JobInputType.TEXT, true,
                                null, "Text to process"),
                        JobInputField.choice("priorityClass", "Priority class", false,
                                List.of("normal", "urgent"), "normal", "Application-level class"),
                        new JobInputField("options", "Additional options", JobInputType.JSON, false,
                                "{}", "Optional structured options")))));
    }
}
```

`JobTypeDefinition` declares the registered type, display name, description, and ordered input fields. `JobInputField` supports `TEXT`, `MULTILINE`, `NUMBER`, `BOOLEAN`, `CHOICE`, and `JSON`; each field has a payload key, display label, required flag, optional string default, help text, and choices for `CHOICE`. The wizard validates required values, numbers, booleans, choices, and JSON before constructing the payload. Existing two-argument `JobExecutorRegistration(jobType, executor)` remains supported and yields no form; the shell then uses raw JSON input.

Metadata is prompt guidance, not a security boundary. Do not declare API keys, passwords, tokens, or other secrets as Job payload fields. Keep application secrets in environment variables or secret files.

When submitting through the Picocli command, a JSON payload may be passed with `--payload`. On Windows PowerShell 5.1, use `--payload-file` to avoid native argument quote conversion; it reads a UTF-8 JSON object. The interactive wizard builds the payload from metadata or explicit raw JSON input.

In the plugin JAR, add this UTF-8 file:

```text
META-INF/services/io.github.pandeyayushk.jobstream.executor.JobExecutorProvider
```

Its content is the provider's fully qualified class name, one per line:

```text
example.ExampleExecutorProvider
```

Package the provider class and its application dependencies into your plugin JAR. Compile against the same JobStream version used at runtime. Do not bundle duplicate JobStream core classes into the plugin.

## Load a plugin

For the repository's Windows workflow, place application plugin JARs in `plugins\` and run the menu or Worker launcher:

```powershell
.\js.bat
.\worker.bat --queue default --concurrency 4
```

`js.bat` and `worker.bat` put the application JAR and `plugins\*` on the Java classpath, preserving `JobStreamCli` as the entry point. If the JAR is missing, either launcher builds it with `mvn -DskipTests package`; `--rebuild` forces a build before entering the menu or starting the Worker. The normal `js.bat` arguments are forwarded to Picocli, for example `.\js.bat job status JOB_ID` or `.\js.bat scheduler`.

On POSIX systems, an equivalent launch is:

```sh
java -cp 'target/jobstream-1.0-SNAPSHOT.jar:plugins/*' \
  io.github.pandeyayushk.jobstream.cli.JobStreamCli worker run --queue default --concurrency 4
```

Use `;` instead of `:` as the classpath separator on Windows. The executable shaded JAR retains the normal manifest entry point; the explicit classpath adds external providers.

The Worker fails startup when there is no provider, a provider returns no registrations, or types are registered more than once. The interactive shell remains available without providers and permits manual raw JSON submission, but such Jobs cannot execute until a matching provider is installed. Do not add a dummy production provider to bypass Worker checks. The `docker/test-executor` provider is a test-only fixture.

## Verify

Check Worker options with:

```powershell
java -jar target/jobstream-1.0-SNAPSHOT.jar worker run --help
```

For plugin execution, launch via the classpath command above, then submit a Job whose `--type` exactly matches a registered type. The Worker must consume the same queue selected by submission. `job status <jobId>` reports the persisted lifecycle state.

## Container deployment

Compose mounts `plugins/` read-only at `/opt/jobstream/plugins`; see [Docker Compose deployment](../deployment/docker-compose.md). The Worker service is opt-in because no production executor is included. Add only trusted, application-owned provider JARs to a protected deployment artifact.
