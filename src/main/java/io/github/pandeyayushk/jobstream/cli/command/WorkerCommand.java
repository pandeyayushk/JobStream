package io.github.pandeyayushk.jobstream.cli.command;

import io.github.pandeyayushk.jobstream.cli.CliContext;
import io.github.pandeyayushk.jobstream.cli.JobStreamCli;
import io.github.pandeyayushk.jobstream.cli.format.TableFormatter;
import io.github.pandeyayushk.jobstream.worker.WorkerInfo;
import io.github.pandeyayushk.jobstream.worker.WorkerRegistry;
import io.github.pandeyayushk.jobstream.worker.WorkerRuntime;
import io.github.pandeyayushk.jobstream.runtime.WorkerProcessComposition;
import io.github.pandeyayushk.jobstream.config.RuntimeConfig;
import io.github.pandeyayushk.jobstream.config.RuntimeConfigLoader;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.ParentCommand;

import java.util.ArrayList;
import java.util.List;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.logging.Level;
import java.util.logging.Logger;

@Command(
        name = "worker",
        description = "Inspect or run JobStream workers.",
        mixinStandardHelpOptions = true,
        subcommands = {
                WorkerCommand.ListCommand.class,
                WorkerCommand.RunCommand.class
        }
)
public final class WorkerCommand implements Runnable {

    @ParentCommand
    private JobStreamCli root;

    CliContext context() {
        return root.context();
    }

    @Command(name = "run", description = "Run a claim-aware Worker process.", mixinStandardHelpOptions = true)
    public static final class RunCommand implements Callable<Integer> {
        private static final Logger LOGGER = Logger.getLogger(RunCommand.class.getName());

        @ParentCommand
        private WorkerCommand parent;

        @Option(names = "--queue", description = "Queue consumed by this process (environment: JOBSTREAM_WORKER_QUEUE).")
        private String queue;

        @Option(names = "--concurrency", description = "Maximum simultaneous Jobs (environment: JOBSTREAM_WORKER_CONCURRENCY).")
        private Integer concurrency;

        @Option(names = "--shutdown-timeout-ms", description = "Global graceful shutdown deadline in milliseconds (environment: JOBSTREAM_WORKER_SHUTDOWN_TIMEOUT_MS).")
        private Long shutdownTimeoutMillis;

        @Override
        public Integer call() {
            RuntimeConfig config = resolveRuntimeConfig();
            WorkerProcessComposition composition = WorkerProcessComposition.open(config);
            WorkerRuntime runtime = new WorkerRuntime(composition);
            Thread shutdownHook = new Thread(() -> {
                try { runtime.close(); }
                catch (RuntimeException failure) {
                    LOGGER.log(Level.WARNING, "Worker shutdown did not complete cleanly ({0})",
                            failure.getClass().getSimpleName());
                }
            }, "jobstream-worker-shutdown-" + composition.workerId());
            boolean hookRegistered = false;
            RuntimeException primaryFailure = null;
            try {
                Runtime.getRuntime().addShutdownHook(shutdownHook);
                hookRegistered = true;
                runtime.start();
                System.out.println("JobStream worker started (id: " + composition.workerId() + ", queue: "
                        + config.worker().queueName() + ", concurrency: " + config.worker().concurrency() + ")");
                runtime.awaitTermination();
                return 0;
            } catch (RuntimeException failure) {
                primaryFailure = failure;
                throw failure;
            } finally {
                if (hookRegistered) {
                    try { Runtime.getRuntime().removeShutdownHook(shutdownHook); }
                    catch (IllegalStateException shutdownInProgress) {
                        // The registered hook owns cleanup while the JVM is shutting down.
                    }
                }
                try { runtime.close(); }
                catch (RuntimeException closeFailure) {
                    if (primaryFailure != null) primaryFailure.addSuppressed(closeFailure);
                    else throw closeFailure;
                }
            }
        }

        RuntimeConfig resolveRuntimeConfig() {
            Map<String, String> overrides = new LinkedHashMap<>();
            if (queue != null) overrides.put(RuntimeConfigLoader.WORKER_QUEUE, queue);
            if (concurrency != null) overrides.put(RuntimeConfigLoader.WORKER_CONCURRENCY,
                    concurrency.toString());
            if (shutdownTimeoutMillis != null) overrides.put(RuntimeConfigLoader.WORKER_SHUTDOWN_TIMEOUT_MS,
                    shutdownTimeoutMillis.toString());
            return parent.root.runtimeConfig(overrides);
        }
    }

    @Override
    public void run() {
        System.out.println(
                "Use 'jobstream worker --help' for available commands."
        );
    }

    @Command(
            name = "list",
            description = "List currently registered workers.",
            mixinStandardHelpOptions = true
    )
    public static final class ListCommand implements Callable<Integer> {

        @ParentCommand
        private WorkerCommand parent;

        @Override
        public Integer call() {
            WorkerRegistry registry = parent.context().workerRegistry();
            List<WorkerInfo> workers = registry.listActiveWorkers();

            if (workers.isEmpty()) {
                System.out.println("No registered workers.");
                return 0;
            }

            List<List<String>> rows = new ArrayList<>();
            for (WorkerInfo worker : workers) {
                rows.add(List.of(
                        worker.workerId().toString(),
                        worker.status().name(),
                        worker.startedAt().toString()
                ));
            }

            System.out.print(
                    TableFormatter.format(
                            List.of("WORKER ID", "STATUS", "STARTED AT"),
                            rows
                    )
            );
            return 0;
        }
    }
}
