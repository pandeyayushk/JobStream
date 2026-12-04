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

## Provider and service descriptor

Create a `JobExecutorProvider` returning explicit `JobExecutorRegistration` mappings:

```java
package example;

import io.github.pandeyayushk.jobstream.executor.JobExecutorProvider;
import io.github.pandeyayushk.jobstream.executor.JobExecutorRegistration;
import java.util.Collection;
import java.util.List;

public final class ExampleExecutorProvider implements JobExecutorProvider {
    @Override
    public Collection<JobExecutorRegistration> executors() {
        return List.of(new JobExecutorRegistration("example-task", new ExampleTaskExecutor()));
    }
}
```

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

For the repository's Windows workflow, place application plugin JARs in `plugins\` and run:

```powershell
.\worker.bat --queue default --concurrency 4
```

`worker.bat` puts the application JAR and `plugins\*` on the Java classpath, preserving `JobStreamCli` as the entry point. The general `js.bat` uses `java -jar`, so it does not load external plugin JARs.

On POSIX systems, an equivalent launch is:

```sh
java -cp 'target/jobstream-1.0-SNAPSHOT.jar:plugins/*' \
  io.github.pandeyayushk.jobstream.cli.JobStreamCli worker run --queue default --concurrency 4
```

Use `;` instead of `:` as the classpath separator on Windows. The executable shaded JAR retains the normal manifest entry point; the explicit classpath is needed only to add external providers.

The Worker fails startup when there is no provider, a provider returns no registrations, or types are registered more than once. Do not add a dummy production provider to bypass these checks. The `docker/test-executor` provider is a test-only fixture.

## Verify

Check Worker options with:

```powershell
java -jar target/jobstream-1.0-SNAPSHOT.jar worker run --help
```

For plugin execution, launch via the classpath command above, then submit a Job whose `--type` exactly matches a registered type. The Worker must consume the same queue selected by submission. `job status <jobId>` reports the persisted lifecycle state.

## Container deployment

Compose mounts `plugins/` read-only at `/opt/jobstream/plugins`; see [Docker Compose deployment](../deployment/docker-compose.md). The Worker service is opt-in because no production executor is included. Add only trusted, application-owned provider JARs to a protected deployment artifact.
