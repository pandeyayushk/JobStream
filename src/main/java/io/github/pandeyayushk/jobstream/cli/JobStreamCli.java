package io.github.pandeyayushk.jobstream.cli;

import io.github.pandeyayushk.jobstream.cli.command.ApiCommand;
import io.github.pandeyayushk.jobstream.cli.command.DlqCommand;
import io.github.pandeyayushk.jobstream.cli.command.JobCommand;
import io.github.pandeyayushk.jobstream.cli.command.QueueCommand;
import io.github.pandeyayushk.jobstream.cli.command.SchedulerCommand;
import io.github.pandeyayushk.jobstream.cli.command.WorkerCommand;
import io.github.pandeyayushk.jobstream.config.RuntimeConfig;
import io.github.pandeyayushk.jobstream.config.RuntimeConfigLoader;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;

import java.util.concurrent.Callable;
import java.util.LinkedHashMap;
import java.util.Map;

@Command(
        name = "jobstream",
        description = "Command-line interface for JobStream.",
        mixinStandardHelpOptions = true,
        version = "JobStream 1.0-SNAPSHOT",
        subcommands = {
                JobCommand.class,
                QueueCommand.class,
                WorkerCommand.class,
                SchedulerCommand.class,
                DlqCommand.class,
                ApiCommand.class
        }
)
public final class JobStreamCli implements Callable<Integer> {

    @Option(names = "--host", description = "Redis host (environment: JOBSTREAM_REDIS_HOST).")
    private String host;

    @Option(names = "--port", description = "Redis port (environment: JOBSTREAM_REDIS_PORT).")
    private Integer port;

    @Option(names = "--redis-connect-timeout-ms", description = "Redis connection timeout in milliseconds.")
    private Long redisConnectTimeoutMillis;

    @Option(names = "--redis-command-timeout-ms", description = "Redis command timeout in milliseconds.")
    private Long redisCommandTimeoutMillis;

    @Option(names = "--worker-queue", description = "Configured Worker queue (environment: JOBSTREAM_WORKER_QUEUE).")
    private String workerQueue;

    @Option(names = "--worker-concurrency", description = "Configured Worker concurrency.")
    private Integer workerConcurrency;

    @Option(names = "--worker-shutdown-timeout-ms", description = "Configured Worker shutdown timeout in milliseconds.")
    private Long workerShutdownTimeoutMillis;

    @Option(names = "--scheduler-poll-interval-ms", description = "Configured scheduler poll interval in milliseconds.")
    private Long schedulerPollIntervalMillis;

    @Option(names = "--scheduler-batch-size", description = "Configured scheduler batch size.")
    private Integer schedulerBatchSize;

    private String programmaticRedisPassword;

    private CliContext context;
    private final Map<String, String> environment;

    public JobStreamCli() {
        this(System.getenv());
    }

    /** Environment-injected constructor for embedders and configuration-boundary tests. */
    public JobStreamCli(Map<String, String> environment) {
        this.environment = Map.copyOf(environment);
    }

    JobStreamCli(String host, int port) {
        this();
        this.host = host;
        this.port = port;
    }

    JobStreamCli(String host, int port, String redisPassword) {
        this(host, port);
        this.programmaticRedisPassword = redisPassword;
    }

    @Override
    public Integer call() {
        return 0;
    }

    public String getHost() {
        return runtimeConfig().redis().host();
    }

    public int getPort() {
        return runtimeConfig().redis().port();
    }

    public CliContext context() {
        if (context == null) {
            context = new CliContext(runtimeConfig());
        }

        return context;
    }

    public CliContext context(RuntimeConfig config) {
        if (context == null) context = new CliContext(config);
        if (context.runtimeConfig() != config) {
            throw new IllegalStateException("CLI application context has already been initialized");
        }
        return context;
    }

    public RuntimeConfig runtimeConfig() {
        return runtimeConfig(Map.of());
    }

    public RuntimeConfig runtimeConfig(Map<String, String> commandOverrides) {
        Map<String, String> cli = new LinkedHashMap<>();
        if (host != null) cli.put(RuntimeConfigLoader.REDIS_HOST, host);
        if (port != null) cli.put(RuntimeConfigLoader.REDIS_PORT, port.toString());
        if (redisConnectTimeoutMillis != null) {
            cli.put(RuntimeConfigLoader.REDIS_CONNECT_TIMEOUT_MS, redisConnectTimeoutMillis.toString());
        }
        if (redisCommandTimeoutMillis != null) {
            cli.put(RuntimeConfigLoader.REDIS_COMMAND_TIMEOUT_MS, redisCommandTimeoutMillis.toString());
        }
        if (workerQueue != null) cli.put(RuntimeConfigLoader.WORKER_QUEUE, workerQueue);
        if (workerConcurrency != null) cli.put(RuntimeConfigLoader.WORKER_CONCURRENCY, workerConcurrency.toString());
        if (workerShutdownTimeoutMillis != null) {
            cli.put(RuntimeConfigLoader.WORKER_SHUTDOWN_TIMEOUT_MS, workerShutdownTimeoutMillis.toString());
        }
        if (schedulerPollIntervalMillis != null) {
            cli.put(RuntimeConfigLoader.SCHEDULER_POLL_INTERVAL_MS, schedulerPollIntervalMillis.toString());
        }
        if (schedulerBatchSize != null) cli.put(RuntimeConfigLoader.SCHEDULER_BATCH_SIZE, schedulerBatchSize.toString());
        cli.putAll(commandOverrides);
        RuntimeConfig loaded = RuntimeConfigLoader.load(cli, environment);
        if (programmaticRedisPassword == null) return loaded;
        var prior = loaded.redis();
        var redis = new io.github.pandeyayushk.jobstream.config.RedisConfig(
                prior.host(), prior.port(), programmaticRedisPassword,
                prior.connectTimeout(), prior.commandTimeout());
        return new RuntimeConfig(redis, loaded.api(), loaded.apiAuthentication(), loaded.worker(), loaded.scheduler());
    }

    public static CommandLine createCommandLine(JobStreamCli cli) {
        CommandLine commandLine = new CommandLine(cli);
        commandLine.setExecutionExceptionHandler(
                new CliExecutionExceptionHandler()
        );
        commandLine.setParameterExceptionHandler(
                new CliParameterExceptionHandler()
        );
        return commandLine;
    }

    public static void main(String[] args) {
        JobStreamCli cli = new JobStreamCli();

        if (args.length == 0) {
            new InteractiveShell(cli).run();
            return;
        }

        try {
            int exitCode = createCommandLine(cli).execute(args);
            System.exit(exitCode);
        } finally {
            cli.close();
        }
    }

    public void close() {
        if (context != null) {
            context.close();
        }
    }
}
