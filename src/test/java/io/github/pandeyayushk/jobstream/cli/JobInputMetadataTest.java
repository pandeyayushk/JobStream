package io.github.pandeyayushk.jobstream.cli;

import io.github.pandeyayushk.jobstream.executor.ExecutionResult;
import io.github.pandeyayushk.jobstream.executor.JobExecutorRegistration;
import io.github.pandeyayushk.jobstream.executor.JobInputField;
import io.github.pandeyayushk.jobstream.executor.JobInputType;
import io.github.pandeyayushk.jobstream.executor.JobTypeDefinition;
import io.github.pandeyayushk.jobstream.job.Job;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.io.ByteArrayOutputStream;
import java.io.BufferedReader;
import java.io.PrintStream;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.time.Duration;
import java.util.Map;
import io.github.pandeyayushk.jobstream.config.RuntimeConfig;
import io.github.pandeyayushk.jobstream.worker.WorkerId;

import static org.junit.jupiter.api.Assertions.*;

class JobInputMetadataTest {
    @Test
    void oldRegistrationConstructorRemainsAvailableWithoutMetadata() {
        JobExecutorRegistration registration = new JobExecutorRegistration("legacy", ignored -> ExecutionResult.success());

        assertEquals("legacy", registration.jobType());
        assertTrue(registration.inputDefinition().isEmpty());
    }

    @Test
    void metadataRegistrationMustDescribeTheRegisteredType() {
        JobTypeDefinition definition = new JobTypeDefinition("email.send", "Send email", "Deliver an email",
                List.of(new JobInputField("to", "Recipient", JobInputType.TEXT, true)));
        JobExecutorRegistration registration = new JobExecutorRegistration("email.send",
                ignored -> ExecutionResult.success(), definition);

        assertEquals(definition, registration.inputDefinition().orElseThrow());
        assertThrows(IllegalArgumentException.class, () -> new JobExecutorRegistration("other",
                ignored -> ExecutionResult.success(), definition));
    }

    @Test
    void jobTypeSelectionDistinguishesRegisteredRawCancelledAndInvalid() {
        JobExecutorRegistration registration = new JobExecutorRegistration("task",
                ignored -> ExecutionResult.success());
        List<JobExecutorRegistration> registrations = List.of(registration);

        assertEquals(InteractiveShell.SelectionOutcome.REGISTERED,
                InteractiveShell.selectionFor("1", registrations).outcome());
        assertEquals(InteractiveShell.SelectionOutcome.RAW_JSON,
                InteractiveShell.selectionFor("r", registrations).outcome());
        assertEquals(InteractiveShell.SelectionOutcome.CANCELLED,
                InteractiveShell.selectionFor("q", registrations).outcome());
        assertEquals(InteractiveShell.SelectionOutcome.INVALID,
                InteractiveShell.selectionFor("not-a-choice", registrations).outcome());
        assertEquals(InteractiveShell.SelectionOutcome.RAW_JSON,
                InteractiveShell.selectionFor("m", List.of()).outcome());
        assertEquals(InteractiveShell.SelectionOutcome.INVALID,
                InteractiveShell.selectionFor("r", List.of()).outcome());
    }

    @Test
    void fieldTypesConvertAndValidatePromptValues() {
        assertEquals("hello", InteractiveShell.convertFieldValue(
                new JobInputField("text", "Text", JobInputType.TEXT, true), "hello"));
        assertEquals(new java.math.BigDecimal("12.5"), InteractiveShell.convertFieldValue(
                new JobInputField("amount", "Amount", JobInputType.NUMBER, true), "12.5"));
        assertEquals(Boolean.TRUE, InteractiveShell.convertFieldValue(
                new JobInputField("enabled", "Enabled", JobInputType.BOOLEAN, true), "true"));
        JobInputField choice = JobInputField.choice("region", "Region", true,
                List.of("east", "west"), null, "");
        assertEquals("west", InteractiveShell.convertFieldValue(choice, "west"));
        assertThrows(IllegalArgumentException.class, () -> InteractiveShell.convertFieldValue(choice, "north"));
        assertThrows(IllegalArgumentException.class, () -> InteractiveShell.convertFieldValue(
                new JobInputField("amount", "Amount", JobInputType.NUMBER, true), "many"));
    }

    @Test
    void jsonFieldsBecomeStructuredPayloadValues() {
        Object value = InteractiveShell.convertFieldValue(
                new JobInputField("options", "Options", JobInputType.JSON, true), "{\"enabled\":true}");
        assertInstanceOf(java.util.Map.class, value);
        assertThrows(IllegalArgumentException.class, () -> InteractiveShell.convertFieldValue(
                new JobInputField("options", "Options", JobInputType.JSON, true), "{broken"));
    }

    @Test
    void wizardBuildsPayloadAndSubmitsOnlyAfterConfirmation() {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        JobTypeDefinition definition = new JobTypeDefinition("message.send", "Send message", "Creates a message",
                List.of(new JobInputField("to", "Recipient", JobInputType.TEXT, true),
                        JobInputField.choice("channel", "Channel", false,
                                List.of("email", "sms"), null, "Optional delivery channel")));
        CapturingSubmissionActions submission = new CapturingSubmissionActions(List.of(
                new JobExecutorRegistration("message.send", ignored -> ExecutionResult.success(), definition)));
        String input = String.join("\n", "99", "1", "recipient@example.test", "", "", "-2", "1500", "yes", "");
        InteractiveShell shell = new InteractiveShell(new JobStreamCli("127.0.0.1", 1),
                new BufferedReader(new StringReader(input)),
                new PrintStream(bytes, true, StandardCharsets.UTF_8), new FakeRuntimeFactory(), submission);

        assertTrue(shell.executeLine("2"));

        assertEquals(1, submission.submitCalls);
        assertEquals("recipient@example.test", submission.submittedJob.payload().getString("to").orElseThrow());
        assertFalse(submission.submittedJob.payload().containsKey("channel"));
        assertEquals(-2, submission.submittedJob.priority());
        assertEquals("default", submission.queue);
        assertEquals(Duration.ofMillis(1500), submission.delay);
        assertTrue(bytes.toString(StandardCharsets.UTF_8).contains("Submission preview"));
        assertTrue(bytes.toString(StandardCharsets.UTF_8).contains("Invalid Job type selection"));
        assertTrue(bytes.toString(StandardCharsets.UTF_8).contains("Job submitted successfully."));
        shell.close();
    }

    @Test
    void wizardCancellationDoesNotSubmitAndRawJsonWorksWithoutProviders() {
        ByteArrayOutputStream cancelledBytes = new ByteArrayOutputStream();
        JobTypeDefinition definition = new JobTypeDefinition("task", "Task", "",
                List.of(new JobInputField("name", "Name", JobInputType.TEXT, true)));
        CapturingSubmissionActions cancelledSubmission = new CapturingSubmissionActions(List.of(
                new JobExecutorRegistration("task", ignored -> ExecutionResult.success(), definition)));
        InteractiveShell cancelled = new InteractiveShell(new JobStreamCli("127.0.0.1", 1),
                new BufferedReader(new StringReader("q\n")),
                new PrintStream(cancelledBytes, true, StandardCharsets.UTF_8), new FakeRuntimeFactory(), cancelledSubmission);
        assertTrue(cancelled.executeLine("2"));
        assertEquals(0, cancelledSubmission.submitCalls);
        cancelled.close();

        CapturingSubmissionActions rawSubmission = new CapturingSubmissionActions(List.of());
        String rawInput = String.join("\n", "m", "manual-task", "{\"nested\":{\"enabled\":true}}", "", "0", "0", "y", "");
        InteractiveShell raw = new InteractiveShell(new JobStreamCli("127.0.0.1", 1),
                new BufferedReader(new StringReader(rawInput)),
                new PrintStream(new ByteArrayOutputStream(), true, StandardCharsets.UTF_8),
                new FakeRuntimeFactory(), rawSubmission);
        assertTrue(raw.executeLine("2"));
        assertEquals(1, rawSubmission.submitCalls);
        assertEquals("manual-task", rawSubmission.submittedJob.type());
        assertInstanceOf(Map.class, rawSubmission.submittedJob.payload().asMap().get("nested"));
        raw.close();
    }

    @Test
    void definitionsRejectDuplicatePayloadKeysAndChoiceFieldsWithoutChoices() {
        assertThrows(IllegalArgumentException.class, () -> JobInputField.choice("x", "X", true,
                List.of(), null, ""));
        assertThrows(IllegalArgumentException.class, () -> new JobTypeDefinition("sample", "Sample", "",
                List.of(new JobInputField("x", "One", JobInputType.TEXT, false),
                        new JobInputField("x", "Two", JobInputType.TEXT, false))));
    }

    @Test
    void menuRejectsInvalidNumberAndKeepsHelpShortcutAvailableWithoutRedis() {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        PrintStream output = new PrintStream(bytes, true, StandardCharsets.UTF_8);
        InteractiveShell shell = new InteractiveShell(new JobStreamCli("127.0.0.1", 1),
                new BufferedReader(new StringReader("")), output);

        assertTrue(shell.executeLine("8"));
        assertTrue(shell.executeLine("7"));
        assertTrue(shell.executeLine("help"));
        assertFalse(shell.executeLine("0"));
        shell.close();

        String text = bytes.toString(StandardCharsets.UTF_8);
        assertTrue(text.contains("Invalid menu selection"));
        assertTrue(text.contains("Redis: 127.0.0.1:1"));
        assertTrue(text.contains("submit <type> <json>"));
    }

    @Test
    void serviceMenuStartsAndStopsMultipleManagedWorkersAndScheduler() {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        FakeRuntimeFactory runtimes = new FakeRuntimeFactory();
        String input = String.join("\n", "1", "3", "batch", "2", "3", "fast",
                "4", "5", "2", "4", "1", "2", "0", "");
        InteractiveShell shell = new InteractiveShell(new JobStreamCli("127.0.0.1", 1),
                new BufferedReader(new StringReader(input)), new PrintStream(bytes, true, StandardCharsets.UTF_8), runtimes);

        assertTrue(shell.executeLine("1"));
        shell.close();

        assertEquals(1, runtimes.schedulerStarts);
        assertEquals(2, runtimes.workers.size());
        assertEquals(List.of("batch", "fast"), runtimes.workers.stream().map(w -> w.queue()).toList());
        assertEquals(1, runtimes.scheduler.closes);
        assertTrue(runtimes.workers.stream().allMatch(w -> w.runtime().state() == InteractiveShell.ServiceState.STOPPED));
        String text = bytes.toString(StandardCharsets.UTF_8);
        assertTrue(text.contains("Worker started (id:"));
        assertTrue(text.contains("concurrency=4"));
        assertTrue(text.contains("Scheduler: RUNNING (this shell)"));
        assertTrue(text.contains("RUNNING queue=batch, concurrency=2 (this shell)"));
        assertTrue(text.contains("Scheduler stopped."), text);
    }

    @Test
    void serviceListingShowsObservedRuntimeStates() {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        FakeRuntimeFactory runtimes = new FakeRuntimeFactory();
        runtimes.schedulerStateAfterWorkerStart = InteractiveShell.ServiceState.STOPPED;
        runtimes.workerStateAfterStart = InteractiveShell.ServiceState.FAILED;
        String input = String.join("\n", "1", "1", "3", "queue-a", "2", "5", "0", "");
        InteractiveShell shell = new InteractiveShell(new JobStreamCli("127.0.0.1", 1),
                new BufferedReader(new StringReader(input)),
                new PrintStream(bytes, true, StandardCharsets.UTF_8), runtimes);

        assertTrue(shell.executeLine("1"));

        String text = bytes.toString(StandardCharsets.UTF_8);
        assertTrue(text.contains("Scheduler: STOPPED (this shell)"));
        assertTrue(text.contains("Worker " + runtimes.workers.getFirst().workerId()
                + ": FAILED queue=queue-a, concurrency=2 (this shell)"));
        assertTrue(text.contains("Registered Workers:"));
        shell.close();
    }

    @Test
    void shellExitStopsEveryOwnedRuntimeExactlyOnce() {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        FakeRuntimeFactory runtimes = new FakeRuntimeFactory();
        String input = String.join("\n", "1", "1", "3", "", "1", "0", "");
        InteractiveShell shell = new InteractiveShell(new JobStreamCli("127.0.0.1", 1),
                new BufferedReader(new StringReader(input)), new PrintStream(bytes, true, StandardCharsets.UTF_8), runtimes);

        assertTrue(shell.executeLine("1"));
        assertFalse(shell.executeLine("0"));
        shell.close();
        shell.close();

        assertEquals(1, runtimes.scheduler.closes);
        assertEquals(1, ((FakeRuntime) runtimes.workers.getFirst().runtime()).closes);
    }

    private static final class FakeRuntimeFactory implements InteractiveShell.RuntimeFactory {
        private FakeRuntime scheduler;
        private int schedulerStarts;
        private InteractiveShell.ServiceState schedulerStateAfterWorkerStart;
        private InteractiveShell.ServiceState workerStateAfterStart;
        private final List<InteractiveShell.ManagedWorker> workers = new ArrayList<>();

        @Override
        public InteractiveShell.ManagedRuntime startScheduler(RuntimeConfig config) {
            schedulerStarts++;
            scheduler = new FakeRuntime();
            return scheduler;
        }

        @Override
        public InteractiveShell.ManagedWorker startWorker(RuntimeConfig config, String queue, int concurrency) {
            InteractiveShell.ManagedRuntime runtime = new FakeRuntime();
            if (workerStateAfterStart != null) ((FakeRuntime) runtime).state = workerStateAfterStart;
            if (scheduler != null && schedulerStateAfterWorkerStart != null) {
                scheduler.state = schedulerStateAfterWorkerStart;
            }
            InteractiveShell.ManagedWorker worker = new InteractiveShell.ManagedWorker(runtime,
                    WorkerId.generate(), queue, concurrency);
            workers.add(worker);
            return worker;
        }
    }

    private static final class FakeRuntime implements InteractiveShell.ManagedRuntime {
        private InteractiveShell.ServiceState state = InteractiveShell.ServiceState.RUNNING;
        private int closes;
        @Override public InteractiveShell.ServiceState state() { return state; }
        @Override public void close() {
            if (state != InteractiveShell.ServiceState.STOPPED) {
                state = InteractiveShell.ServiceState.STOPPED;
                closes++;
            }
        }
    }

    private static final class CapturingSubmissionActions implements InteractiveShell.SubmissionActions {
        private final List<JobExecutorRegistration> registrations;
        private int submitCalls;
        private Job submittedJob;
        private String queue;
        private Duration delay;

        private CapturingSubmissionActions(List<JobExecutorRegistration> registrations) {
            this.registrations = registrations;
        }

        @Override public List<JobExecutorRegistration> discover() { return registrations; }

        @Override
        public Job submit(Job job, String queue, Duration delay) {
            submitCalls++;
            submittedJob = job;
            this.queue = queue;
            this.delay = delay;
            return job;
        }
    }
}
