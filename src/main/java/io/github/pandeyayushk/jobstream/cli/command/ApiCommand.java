package io.github.pandeyayushk.jobstream.cli.command;

import io.github.pandeyayushk.jobstream.cli.CliContext;
import io.github.pandeyayushk.jobstream.cli.JobStreamCli;
import io.github.pandeyayushk.jobstream.config.ApiConfig;
import io.github.pandeyayushk.jobstream.api.JobStreamApiServer;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.ParentCommand;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import java.util.logging.Logger;

/** Starts the embedded management HTTP API over the CLI's shared application context. */
@Command(
        name = "api",
        description = "Start the JobStream management HTTP API.",
        mixinStandardHelpOptions = true
)
public final class ApiCommand implements Callable<Integer> {
    private static final Logger LOGGER = Logger.getLogger(ApiCommand.class.getName());
    @ParentCommand
    private JobStreamCli root;

    @Option(names = "--bind-address", description = "API bind address (default: ${DEFAULT-VALUE}).",
            defaultValue = ApiConfig.DEFAULT_BIND_ADDRESS)
    private String bindAddress = ApiConfig.DEFAULT_BIND_ADDRESS;

    @Option(names = "--api-port", description = "API TCP port (default: ${DEFAULT-VALUE}).",
            defaultValue = "" + ApiConfig.DEFAULT_PORT)
    private int apiPort = ApiConfig.DEFAULT_PORT;

    @Option(names = "--allow-remote", description = "Allow binding to a non-loopback address. No API authentication is provided.")
    private boolean allowRemote;

    private final CountDownLatch stopSignal = new CountDownLatch(1);
    private final CountDownLatch startedSignal = new CountDownLatch(1);
    private volatile JobStreamApiServer runningServer;

    @Override
    public Integer call() throws Exception {
        validateBinding(bindAddress, allowRemote);
        if (!isLoopback(bindAddress)) {
            LOGGER.warning("The JobStream API has no built-in authentication. Remote binding requires "
                    + "a trusted authenticated proxy or equivalent network controls.");
        }

        CliContext context = root.context();
        JobStreamApiServer server = context.startApiServer(new ApiConfig(
                bindAddress,
                apiPort,
                ApiConfig.DEFAULT_MAX_REQUEST_BODY_BYTES,
                ApiConfig.DEFAULT_EXECUTOR_THREADS,
                ApiConfig.DEFAULT_EXECUTOR_QUEUE_CAPACITY
        ));
        runningServer = server;
        startedSignal.countDown();

        Thread shutdownHook = new Thread(() -> {
            try {
                server.close();
            } finally {
                try {
                    context.close();
                } finally {
                    stopSignal.countDown();
                }
            }
        }, "jobstream-api-shutdown");
        boolean hookRegistered = false;
        try {
            Runtime.getRuntime().addShutdownHook(shutdownHook);
            hookRegistered = true;
            System.out.println("JobStream API listening at http://" + bindAddress + ":" + server.boundPort());
            stopSignal.await();
            return 0;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return 0;
        } finally {
            if (hookRegistered) {
                try {
                    Runtime.getRuntime().removeShutdownHook(shutdownHook);
                } catch (IllegalStateException shutdownInProgress) {
                    // The shutdown hook owns cleanup while JVM shutdown is in progress.
                }
            }
            server.close();
            context.close();
            runningServer = null;
        }
    }

    static void validateBinding(String address, boolean allowRemote) {
        if (!isLoopback(address) && !allowRemote) {
            throw new IllegalArgumentException(
                    "Non-loopback API binding requires --allow-remote; the API has no built-in authentication"
            );
        }
    }

    static boolean isLoopback(String address) {
        try {
            return InetAddress.getByName(address).isLoopbackAddress();
        } catch (UnknownHostException e) {
            throw new IllegalArgumentException("API bind address is invalid", e);
        }
    }

    /** Package-visible lifecycle hooks used by command integration tests. */
    int currentBoundPort() {
        JobStreamApiServer server = runningServer;
        return server == null ? -1 : server.boundPort();
    }

    boolean awaitStarted(long timeout, TimeUnit unit) throws InterruptedException {
        return startedSignal.await(timeout, unit);
    }

    void requestStop() {
        stopSignal.countDown();
    }
}
