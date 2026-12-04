package io.github.pandeyayushk.jobstream.cli.command;

import io.github.pandeyayushk.jobstream.cli.JobStreamCli;
import io.github.pandeyayushk.jobstream.config.RuntimeConfig;
import io.github.pandeyayushk.jobstream.config.RuntimeConfigLoader;
import io.github.pandeyayushk.jobstream.schedule.SchedulerProcessComposition;
import io.github.pandeyayushk.jobstream.schedule.SchedulerRuntime;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.ParentCommand;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.logging.Level;
import java.util.logging.Logger;

/** Starts this process's durable delayed-job polling loop. */
@Command(name = "scheduler", description = "Run the durable delayed-job scheduler.", mixinStandardHelpOptions = true)
public final class SchedulerCommand implements Callable<Integer> {
    private static final Logger LOGGER = Logger.getLogger(SchedulerCommand.class.getName());

    @ParentCommand
    private JobStreamCli root;

    @Option(names = "--poll-interval-ms", description = "Delay between completed polls (environment: JOBSTREAM_SCHEDULER_POLL_INTERVAL_MS).")
    private Long pollIntervalMillis;

    @Option(names = "--batch-size", description = "Maximum due Jobs examined per poll (environment: JOBSTREAM_SCHEDULER_BATCH_SIZE).")
    private Integer batchSize;

    @Override
    public Integer call() {
        RuntimeConfig config = resolveRuntimeConfig();

        SchedulerProcessComposition composition = SchedulerProcessComposition.open(config);
        final SchedulerRuntime runtime;
        final Thread shutdownHook;
        try {
            Duration shutdownWait = SchedulerRuntime.shutdownWaitFor(config.scheduler(),
                    config.redis().connectTimeout(), config.redis().commandTimeout());
            runtime = new SchedulerRuntime(composition, composition.poller(),
                    config.scheduler(), shutdownWait);
            shutdownHook = new Thread(() -> {
                try {
                    runtime.close();
                } catch (RuntimeException failure) {
                    LOGGER.log(Level.WARNING, "Scheduler shutdown did not complete cleanly ({0})",
                            failure.getClass().getSimpleName());
                }
            }, "jobstream-scheduler-shutdown");
        } catch (RuntimeException | Error startupFailure) {
            try {
                composition.close();
            } catch (RuntimeException | Error cleanupFailure) {
                startupFailure.addSuppressed(cleanupFailure);
            }
            throw startupFailure;
        }
        boolean hookRegistered = false;
        RuntimeException primaryFailure = null;
        try {
            runtime.start();
            Runtime.getRuntime().addShutdownHook(shutdownHook);
            hookRegistered = true;
            System.out.println("JobStream scheduler started (poll interval: "
                    + config.scheduler().pollInterval().toMillis() + " ms, batch size: "
                    + config.scheduler().batchSize() + ")");
            runtime.awaitTermination();
            return 0;
        } catch (RuntimeException failure) {
            primaryFailure = failure;
            throw failure;
        } finally {
            if (hookRegistered) {
                try {
                    Runtime.getRuntime().removeShutdownHook(shutdownHook);
                } catch (IllegalStateException shutdownInProgress) {
                    // The shutdown hook is coordinating shutdown.
                }
            }
            try {
                runtime.close();
            } catch (RuntimeException closeFailure) {
                if (primaryFailure != null) primaryFailure.addSuppressed(closeFailure);
                else throw closeFailure;
            }
        }
    }

    RuntimeConfig resolveRuntimeConfig() {
        Map<String, String> overrides = new LinkedHashMap<>();
        if (pollIntervalMillis != null) {
            overrides.put(RuntimeConfigLoader.SCHEDULER_POLL_INTERVAL_MS, pollIntervalMillis.toString());
        }
        if (batchSize != null) overrides.put(RuntimeConfigLoader.SCHEDULER_BATCH_SIZE, batchSize.toString());
        return root.runtimeConfig(overrides);
    }
}
