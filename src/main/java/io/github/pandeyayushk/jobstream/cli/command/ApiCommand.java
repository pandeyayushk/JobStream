package io.github.pandeyayushk.jobstream.cli.command;

import io.github.pandeyayushk.jobstream.cli.CliContext;
import io.github.pandeyayushk.jobstream.cli.JobStreamCli;
import io.github.pandeyayushk.jobstream.config.ApiConfig;
import io.github.pandeyayushk.jobstream.config.ApiAuthenticationConfig;
import io.github.pandeyayushk.jobstream.config.RuntimeConfig;
import io.github.pandeyayushk.jobstream.config.RuntimeConfigLoader;
import io.github.pandeyayushk.jobstream.api.JobStreamApiServer;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.ParentCommand;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.logging.Logger;

/** Starts the embedded management HTTP API over the CLI's shared application context. */
@Command(
        name = "api",
        description = "Start the JobStream management HTTP API. Optional bearer authentication is configured through JOBSTREAM_API_AUTH_TOKEN or JOBSTREAM_API_AUTH_TOKEN_FILE.",
        mixinStandardHelpOptions = true
)
public final class ApiCommand implements Callable<Integer> {
    private static final Logger LOGGER = Logger.getLogger(ApiCommand.class.getName());
    @ParentCommand
    private JobStreamCli root;

    @Option(names = "--bind-address", description = "API bind address (environment: JOBSTREAM_API_BIND_ADDRESS).")
    private String bindAddress;

    @Option(names = "--api-port", description = "API TCP port (environment: JOBSTREAM_API_PORT).")
    private Integer apiPort;

    @Option(names = "--allow-remote", description = "Allow non-loopback binding when API bearer authentication is configured.")
    private boolean allowRemote;

    private final CountDownLatch stopSignal = new CountDownLatch(1);
    private final CountDownLatch startedSignal = new CountDownLatch(1);
    private volatile JobStreamApiServer runningServer;

    @Override
    public Integer call() throws Exception {
        Map<String, String> cliOverrides = new LinkedHashMap<>();
        if (bindAddress != null) cliOverrides.put(RuntimeConfigLoader.API_BIND_ADDRESS, bindAddress);
        if (apiPort != null) cliOverrides.put(RuntimeConfigLoader.API_PORT, apiPort.toString());
        RuntimeConfig runtimeConfig = root.runtimeConfig(cliOverrides);
        ApiConfig apiConfig = runtimeConfig.api();
        validateBinding(apiConfig.bindAddress(), allowRemote, runtimeConfig.apiAuthentication());
        if (!isLoopback(apiConfig.bindAddress())) {
            LOGGER.warning("Remote API binding is enabled with bearer authentication. TLS must terminate at a "
                    + "trusted proxy and network access to the listener must remain restricted.");
        }

        CliContext context = root.context(runtimeConfig);
        JobStreamApiServer server = context.startApiServer(apiConfig);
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
            System.out.println("JobStream API listening at http://" + apiConfig.bindAddress() + ":" + server.boundPort());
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

    static void validateBinding(String address, boolean allowRemote, ApiAuthenticationConfig authentication) {
        if (isLoopback(address)) return;
        if (!authentication.enabled()) {
            throw new IllegalArgumentException("Non-loopback API binding requires a configured API bearer token");
        }
        if (!allowRemote) throw new IllegalArgumentException(
                "Non-loopback API binding requires --allow-remote");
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
