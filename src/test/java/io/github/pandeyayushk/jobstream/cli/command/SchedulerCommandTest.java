package io.github.pandeyayushk.jobstream.cli.command;

import io.github.pandeyayushk.jobstream.cli.JobStreamCli;
import org.junit.jupiter.api.Test;
import picocli.CommandLine;

import java.io.ByteArrayOutputStream;
import java.io.PrintWriter;
import java.time.Duration;

import static org.junit.jupiter.api.Assertions.*;

class SchedulerCommandTest {
    @Test
    void schedulerCommandIsRegisteredAndHelpDoesNotConnectToRedis() {
        JobStreamCli cli = new JobStreamCli();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        CommandLine commandLine = JobStreamCli.createCommandLine(cli);
        commandLine.setOut(new PrintWriter(out, true));

        int result = commandLine.execute("scheduler", "--help");

        assertEquals(0, result);
        assertTrue(out.toString().contains("jobstream scheduler"));
        assertTrue(out.toString().contains("--poll-interval-ms"));
        assertTrue(out.toString().contains("--batch-size"));
        assertTrue(JobStreamCli.createCommandLine(new JobStreamCli()).getSubcommands()
                .get("worker").getCommandSpec().subcommands().containsKey("list"));
    }

    @Test
    void resolvesSchedulerOptionsThroughSharedConfigurationLoader() {
        JobStreamCli cli = new JobStreamCli();
        CommandLine commandLine = JobStreamCli.createCommandLine(cli);

        int result = commandLine.execute("scheduler", "--poll-interval-ms", "400", "--batch-size", "23", "--help");
        SchedulerCommand command = (SchedulerCommand) commandLine.getSubcommands().get("scheduler").getCommand();

        assertEquals(0, result);
        assertEquals(Duration.ofMillis(400), command.resolveRuntimeConfig().scheduler().pollInterval());
        assertEquals(23, command.resolveRuntimeConfig().scheduler().batchSize());
    }
}
