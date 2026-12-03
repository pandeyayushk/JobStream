package io.github.pandeyayushk.jobstream.cli.command;

import io.github.pandeyayushk.jobstream.cli.JobStreamCli;
import io.github.pandeyayushk.jobstream.config.RuntimeConfigLoader;
import org.junit.jupiter.api.Test;
import picocli.CommandLine;

import java.io.ByteArrayOutputStream;
import java.io.PrintWriter;
import java.time.Duration;

import static org.junit.jupiter.api.Assertions.*;

class WorkerRunCommandTest {
    @Test
    void runAndListHelpAreRegisteredWithoutConnectingToRedis() {
        JobStreamCli cli = new JobStreamCli();
        CommandLine commandLine = JobStreamCli.createCommandLine(cli);
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        commandLine.setOut(new PrintWriter(output, true));

        assertEquals(0, commandLine.execute("worker", "run", "--help"));
        assertTrue(output.toString().contains("jobstream worker run"));
        assertTrue(output.toString().contains("--shutdown-timeout-ms"));
        assertEquals(0, commandLine.execute("worker", "list", "--help"));
        assertTrue(commandLine.getSubcommands().get("worker").getCommandSpec().subcommands().containsKey("list"));
        cli.close();
    }

    @Test
    void runOptionsOverrideRootWorkerOptionsThroughSharedLoader() {
        JobStreamCli cli = new JobStreamCli();
        CommandLine commandLine = JobStreamCli.createCommandLine(cli);
        assertEquals(0, commandLine.execute("--worker-queue", "root-queue", "worker", "run",
                "--queue", "command-queue", "--concurrency", "7", "--shutdown-timeout-ms", "45000",
                "--help"));
        WorkerCommand.RunCommand run = (WorkerCommand.RunCommand) commandLine.getSubcommands().get("worker")
                .getSubcommands().get("run").getCommand();
        var config = run.resolveRuntimeConfig().worker();
        assertEquals("command-queue", config.queueName());
        assertEquals(7, config.concurrency());
        assertEquals(Duration.ofSeconds(45), config.shutdownTimeout());
        cli.close();
    }

    @Test
    void invalidRunOptionsAreRejectedWithoutFallback() {
        JobStreamCli cli = new JobStreamCli();
        CommandLine commandLine = JobStreamCli.createCommandLine(cli);
        commandLine.parseArgs("worker", "run", "--queue", " ");
        WorkerCommand.RunCommand run = (WorkerCommand.RunCommand) commandLine.getSubcommands().get("worker")
                .getSubcommands().get("run").getCommand();
        IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, run::resolveRuntimeConfig);
        assertTrue(failure.getMessage().contains(RuntimeConfigLoader.WORKER_QUEUE));
        cli.close();
    }
}
