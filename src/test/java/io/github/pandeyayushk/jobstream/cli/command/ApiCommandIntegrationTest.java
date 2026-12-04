package io.github.pandeyayushk.jobstream.cli.command;

import io.github.pandeyayushk.jobstream.cli.CliContext;
import io.github.pandeyayushk.jobstream.cli.JobStreamCli;
import io.github.pandeyayushk.jobstream.config.ApiConfig;
import io.github.pandeyayushk.jobstream.config.ApiAuthenticationConfig;
import io.github.pandeyayushk.jobstream.config.RedisConfig;
import io.github.pandeyayushk.jobstream.queue.QueueRegistry;
import org.junit.jupiter.api.Test;
import picocli.CommandLine;
import redis.clients.jedis.RedisClient;

import java.io.ByteArrayOutputStream;
import java.io.PrintWriter;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ApiCommandIntegrationTest {
    private static final String QUEUE_REGISTRY_KEY = "jobstream:queues";

    @Test
    void apiConfigurationDefaultsToLoopbackAndPort8080() {
        ApiConfig defaults = ApiConfig.defaults();
        assertEquals("127.0.0.1", defaults.bindAddress());
        assertEquals(8080, defaults.port());
    }

    @Test
    void contextRetainsConfiguredRedisHostPortAndOptionalPassword() {
        CliContext context = new CliContext(new RedisConfig("redis.example.test", 6380, "test-secret"));
        try {
            assertEquals("redis.example.test", context.redisConfig().host());
            assertEquals(6380, context.redisConfig().port());
            assertEquals("test-secret", context.redisConfig().password());
        } finally {
            context.close();
        }
    }

    @Test
    void apiCommandHelpDoesNotInitializeRedisAndShowsRuntimeOptions() {
        String token = "helpSecretMustNotAppear_123456789";
        JobStreamCli cli = new JobStreamCli(java.util.Map.of("JOBSTREAM_API_AUTH_TOKEN", token));
        java.io.ByteArrayOutputStream output = new java.io.ByteArrayOutputStream();
        CommandLine commandLine = JobStreamCli.createCommandLine(cli);
        commandLine.setOut(new java.io.PrintWriter(output, true));

        assertEquals(0, commandLine.execute("api", "--help"));
        String help = output.toString();
        assertTrue(help.contains("--bind-address"));
        assertTrue(help.contains("--api-port"));
        assertTrue(help.contains("--allow-remote"));
        assertTrue(help.contains("JOBSTREAM_API_AUTH_TOKEN"));
        assertFalse(help.contains(token));
        cli.close();
    }

    @Test
    void nonLoopbackBindingRequiresExplicitOptIn() {
        JobStreamCli cli = new JobStreamCli();
        java.io.ByteArrayOutputStream errors = new java.io.ByteArrayOutputStream();
        CommandLine commandLine = JobStreamCli.createCommandLine(cli);
        commandLine.setErr(new java.io.PrintWriter(errors, true));

        assertEquals(1, commandLine.execute("api", "--bind-address", "0.0.0.0"));
        assertTrue(errors.toString().contains("requires a configured API bearer token"));
        assertFalse(errors.toString().contains("password"));
        ApiAuthenticationConfig authentication = ApiAuthenticationConfig.bearerToken("highEntropyToken_1234567890");
        assertThrows(IllegalArgumentException.class,
                () -> ApiCommand.validateBinding("0.0.0.0", true, ApiAuthenticationConfig.disabled()));
        assertThrows(IllegalArgumentException.class,
                () -> ApiCommand.validateBinding("0.0.0.0", false, authentication));
        assertDoesNotThrow(() -> ApiCommand.validateBinding("0.0.0.0", true, authentication));
        assertDoesNotThrow(() -> ApiCommand.validateBinding("127.0.0.1", false, ApiAuthenticationConfig.disabled()));
        assertTrue(ApiCommand.isLoopback(ApiConfig.DEFAULT_BIND_ADDRESS));
        assertFalse(ApiCommand.isLoopback("0.0.0.0"));
        cli.close();
    }

    @Test
    void apiCommandStartsRemoteOnlyWithTokenAndExplicitOptIn() throws Exception {
        String token = "testRemoteBearerToken_1234567890";
        String redisHost = io.github.pandeyayushk.jobstream.testutil.RedisTestSupport.redisHost();
        int redisPort = io.github.pandeyayushk.jobstream.testutil.RedisTestSupport.redisPort();
        JobStreamCli cli = new JobStreamCli(java.util.Map.of(
                "JOBSTREAM_API_AUTH_TOKEN", token));
        CommandLine commandLine = JobStreamCli.createCommandLine(cli);
        ByteArrayOutputStream stdout = new ByteArrayOutputStream();
        ByteArrayOutputStream stderr = new ByteArrayOutputStream();
        commandLine.setOut(new PrintWriter(stdout, true));
        commandLine.setErr(new PrintWriter(stderr, true));
        ApiCommand command = (ApiCommand) commandLine.getSubcommands().get("api").getCommand();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<Integer> result = executor.submit(() -> commandLine.execute(
                    "--host", redisHost, "--port", Integer.toString(redisPort),
                    "api", "--bind-address", "0.0.0.0",
                    "--api-port", "0", "--allow-remote"));
            assertApiStarted(command, result, stdout, stderr);
            int port = command.currentBoundPort();
            HttpResponse<String> rejected = HttpClient.newHttpClient().send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/metrics"))
                            .timeout(Duration.ofSeconds(3)).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(401, rejected.statusCode());
            HttpResponse<String> allowed = HttpClient.newHttpClient().send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/metrics"))
                            .header("Authorization", "Bearer " + token)
                            .timeout(Duration.ofSeconds(3)).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, allowed.statusCode());
            command.requestStop();
            assertEquals(0, result.get(5, TimeUnit.SECONDS));
        } finally {
            command.requestStop();
            cli.close();
            executor.shutdownNow();
        }
    }

    @Test
    void commandStartsConfiguredLoopbackServerAndClosesOnStop() throws Exception {
        String redisHost = io.github.pandeyayushk.jobstream.testutil.RedisTestSupport.redisHost();
        int redisPort = io.github.pandeyayushk.jobstream.testutil.RedisTestSupport.redisPort();
        JobStreamCli cli = new JobStreamCli();
        CommandLine commandLine = JobStreamCli.createCommandLine(cli);
        ByteArrayOutputStream stdout = new ByteArrayOutputStream();
        ByteArrayOutputStream stderr = new ByteArrayOutputStream();
        commandLine.setOut(new PrintWriter(stdout, true));
        commandLine.setErr(new PrintWriter(stderr, true));
        ApiCommand command = (ApiCommand) commandLine.getSubcommands().get("api").getCommand();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<Integer> result = executor.submit(
                    () -> commandLine.execute("--host", redisHost, "--port",
                            Integer.toString(redisPort), "api",
                            "--bind-address", "127.0.0.1", "--api-port", "0")
            );
            assertApiStarted(command, result, stdout, stderr);
            int port = command.currentBoundPort();
            HttpResponse<String> live = HttpClient.newHttpClient().send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/health/live"))
                            .timeout(Duration.ofSeconds(3)).GET().build(),
                    HttpResponse.BodyHandlers.ofString()
            );
            assertEquals(200, live.statusCode());
            command.requestStop();
            assertEquals(0, result.get(5, TimeUnit.SECONDS));
            assertEquals(-1, command.currentBoundPort());
        } finally {
            command.requestStop();
            cli.close();
            executor.shutdownNow();
        }
    }

    @Test
    void apiStartupBackfillsLegacyAndPriorityQueuesBeforeReturningServer() {
        String suffix = UUID.randomUUID().toString();
        String legacyName = "legacy-" + suffix;
        String priorityName = "priority-" + suffix;
        String legacyKey = "jobstream:queue:" + legacyName;
        String priorityKey = "jobstream:priority-queue:" + priorityName;
        try (RedisClient redis = RedisClient.create(io.github.pandeyayushk.jobstream.testutil.RedisTestSupport.redisUri())) {
            redis.lpush(legacyKey, "legacy-entry");
            redis.zadd(priorityKey, 0, "priority-entry");
            redis.srem(QUEUE_REGISTRY_KEY, legacyName, priorityName);

            CliContext context = new CliContext(new RedisConfig("localhost",
                    io.github.pandeyayushk.jobstream.testutil.RedisTestSupport.redisPort(), null));
            try {
                var server = context.startApiServer(new ApiConfig("127.0.0.1", 0,
                        ApiConfig.DEFAULT_MAX_REQUEST_BODY_BYTES, 2, 16));
                try {
                    QueueRegistry registry = context.queueRegistry();
                    assertTrue(registry.listQueues().contains(legacyName));
                    assertTrue(registry.listQueues().contains(priorityName));
                    assertTrue(server.boundPort() > 0);
                } finally {
                    server.close();
                }
            } finally {
                context.close();
                redis.del(legacyKey, priorityKey);
                redis.srem(QUEUE_REGISTRY_KEY, legacyName, priorityName);
                redis.del("jobstream:priority-sequence:" + legacyName,
                        "jobstream:priority-sequence:" + priorityName,
                        "jobstream:priority-members:" + legacyName,
                        "jobstream:priority-members:" + priorityName);
            }
        }
    }

    @Test
    void backfillFailurePreventsApiStartupAndClosesContext() {
        CliContext context = new CliContext(new RedisConfig("127.0.0.1", 1, null));
        try {
            assertThrows(RuntimeException.class, () -> context.startApiServer(
                    new ApiConfig("127.0.0.1", 0,
                            ApiConfig.DEFAULT_MAX_REQUEST_BODY_BYTES, 2, 16)));
        } finally {
            context.close();
        }
    }

    @Test
    void contextClosesOwnedApiServerBeforeItsRedisCompositionAndIsIdempotent() {
        CliContext context = new CliContext(new RedisConfig("localhost",
                io.github.pandeyayushk.jobstream.testutil.RedisTestSupport.redisPort(), null));
        var server = context.startApiServer(new ApiConfig("127.0.0.1", 0,
                ApiConfig.DEFAULT_MAX_REQUEST_BODY_BYTES, 2, 16));

        context.close();
        context.close();
        server.close();

        assertThrows(IllegalStateException.class, server::boundPort);
    }

    private static void assertApiStarted(ApiCommand command, Future<Integer> commandResult,
                                         ByteArrayOutputStream stdout, ByteArrayOutputStream stderr)
            throws Exception {
        if (command.awaitStarted(10, TimeUnit.SECONDS)) return;

        String resultDescription = "still running without reporting startup";
        if (commandResult.isDone()) {
            try {
                resultDescription = "exited with code " + commandResult.get();
            } catch (ExecutionException failure) {
                resultDescription = "failed with " + failure.getCause();
            }
        }
        throw new AssertionError("API command did not start: " + resultDescription
                + "; stdout=" + stdout + "; stderr=" + stderr);
    }
}
