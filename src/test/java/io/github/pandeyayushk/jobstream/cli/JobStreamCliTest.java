package io.github.pandeyayushk.jobstream.cli;

import org.junit.jupiter.api.Test;
import picocli.CommandLine;

import java.io.ByteArrayOutputStream;
import java.io.PrintWriter;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JobStreamCliTest {

    @Test
    void usesDefaultRedisConfiguration() {
        JobStreamCli cli = new JobStreamCli(java.util.Map.of());

        int exitCode = createCommandLine(cli).execute();

        assertEquals(0, exitCode);
        assertEquals("localhost", cli.getHost());
        assertEquals(6379, cli.getPort());
    }

    @Test
    void parsesCustomRedisConfiguration() {
        JobStreamCli cli = new JobStreamCli();

        int exitCode = createCommandLine(cli).execute(
                "--host", "redis.example.com",
                "--port", "6380"
        );

        assertEquals(0, exitCode);
        assertEquals("redis.example.com", cli.getHost());
        assertEquals(6380, cli.getPort());
    }

    @Test
    void acceptsRuntimeSettingsAsPicocliOverridesAndPreservesWorkerCommands() {
        JobStreamCli cli = new JobStreamCli();

        int exitCode = createCommandLine(cli).execute(
                "--host", "cli-redis",
                "--port", "6382",
                "--redis-command-timeout-ms", "1500",
                "--worker-queue", "email",
                "--worker-concurrency", "12",
                "--worker-shutdown-timeout-ms", "45000",
                "--scheduler-poll-interval-ms", "500",
                "--scheduler-batch-size", "32"
        );

        assertEquals(0, exitCode);
        assertEquals("cli-redis", cli.runtimeConfig().redis().host());
        assertEquals(6382, cli.runtimeConfig().redis().port());
        assertEquals(java.time.Duration.ofMillis(1500), cli.runtimeConfig().redis().commandTimeout());
        assertEquals("email", cli.runtimeConfig().worker().queueName());
        assertEquals(12, cli.runtimeConfig().worker().concurrency());
        assertEquals(java.time.Duration.ofSeconds(45), cli.runtimeConfig().worker().shutdownTimeout());
        assertEquals(java.time.Duration.ofMillis(500), cli.runtimeConfig().scheduler().pollInterval());
        assertEquals(32, cli.runtimeConfig().scheduler().batchSize());
        assertTrue(createCommandLine(new JobStreamCli()).getSubcommands()
                .get("worker").getCommandSpec().subcommands().containsKey("list"));
        assertTrue(createCommandLine(new JobStreamCli()).getSubcommands()
                .get("worker").getCommandSpec().subcommands().containsKey("run"));
    }

    @Test
    void supportsHelpOptionWithoutConnectingToRedis() {
        JobStreamCli cli = new JobStreamCli();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        CommandLine commandLine = createCommandLine(cli);
        commandLine.setOut(new PrintWriter(out, true));

        int exitCode = commandLine.execute("--help");

        assertEquals(0, exitCode);
        String help = out.toString();
        assertTrue(help.contains("jobstream"));
        assertTrue(help.contains("job"));
        assertTrue(help.contains("queue"));
        assertTrue(help.contains("worker"));
        assertTrue(help.contains("dlq"));
        assertTrue(help.contains("api"));
        assertTrue(help.contains("scheduler"));
    }

    @Test
    void supportsVersionOptionWithoutConnectingToRedis() {
        JobStreamCli cli = new JobStreamCli();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        CommandLine commandLine = createCommandLine(cli);
        commandLine.setOut(new PrintWriter(out, true));

        int exitCode = commandLine.execute("--version");

        assertEquals(0, exitCode);
        assertTrue(out.toString().contains("JobStream 1.0-SNAPSHOT"));
    }

    @Test
    void showsJobHelpWithoutConnectingToRedis() {
        assertSubcommandHelp("job", "submit", "status");
    }

    @Test
    void showsQueueHelpWithoutConnectingToRedis() {
        assertSubcommandHelp("queue", "size", "peek");
    }

    @Test
    void showsWorkerHelpWithoutConnectingToRedis() {
        assertSubcommandHelp("worker", "list");
    }

    @Test
    void showsDlqHelpWithoutConnectingToRedis() {
        assertSubcommandHelp("dlq", "list", "requeue", "purge");
    }

    @Test
    void rejectsUnknownOption() {
        JobStreamCli cli = new JobStreamCli();
        ByteArrayOutputStream err = new ByteArrayOutputStream();
        CommandLine commandLine = createCommandLine(cli);
        commandLine.setErr(new PrintWriter(err, true));

        int exitCode = commandLine.execute("--unknown");

        assertNotEquals(0, exitCode);
        assertTrue(err.toString().contains("Error:"));
    }

    @Test
    void rejectsUnknownCommand() {
        JobStreamCli cli = new JobStreamCli();
        ByteArrayOutputStream err = new ByteArrayOutputStream();
        CommandLine commandLine = createCommandLine(cli);
        commandLine.setErr(new PrintWriter(err, true));

        int exitCode = commandLine.execute("not-a-command");

        assertNotEquals(0, exitCode);
        assertTrue(err.toString().contains("Error:"));
    }

    @Test
    void rejectsInvalidPortValue() {
        JobStreamCli cli = new JobStreamCli();
        ByteArrayOutputStream err = new ByteArrayOutputStream();
        CommandLine commandLine = createCommandLine(cli);
        commandLine.setErr(new PrintWriter(err, true));

        int exitCode = commandLine.execute("--port", "not-a-number");

        assertNotEquals(0, exitCode);
        assertTrue(err.toString().contains("Error:"));
    }

    @Test
    void exposesCliContext() {
        JobStreamCli cli = new JobStreamCli();

        createCommandLine(cli).execute();

        assertNotNull(cli.context());
        cli.close();
    }

    private static void assertSubcommandHelp(String command, String... expected) {
        JobStreamCli cli = new JobStreamCli();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        CommandLine commandLine = createCommandLine(cli);
        commandLine.setOut(new PrintWriter(out, true));

        int exitCode = commandLine.execute(command, "--help");

        assertEquals(0, exitCode);
        String help = out.toString();
        for (String token : expected) {
            assertTrue(help.contains(token), () -> help + " missing " + token);
        }
    }

    private static CommandLine createCommandLine(JobStreamCli cli) {
        CommandLine commandLine = JobStreamCli.createCommandLine(cli);
        // Picocli lazily wraps process streams; some test runners expose null streams.
        commandLine.setOut(new PrintWriter(new ByteArrayOutputStream(), true));
        commandLine.setErr(new PrintWriter(new ByteArrayOutputStream(), true));
        return commandLine;
    }
}
