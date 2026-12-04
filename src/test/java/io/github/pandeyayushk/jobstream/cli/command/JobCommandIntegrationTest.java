package io.github.pandeyayushk.jobstream.cli.command;

import io.github.pandeyayushk.jobstream.cli.JobStreamCli;
import io.github.pandeyayushk.jobstream.job.Job;
import io.github.pandeyayushk.jobstream.job.JobId;
import io.github.pandeyayushk.jobstream.job.JobStatus;
import io.github.pandeyayushk.jobstream.persistence.JobRepository;
import io.github.pandeyayushk.jobstream.queue.RedisJobQueue;
import io.github.pandeyayushk.jobstream.queue.RedisPriorityQueueStore;
import io.github.pandeyayushk.jobstream.queue.RedisJobSubmissionStore;
import io.github.pandeyayushk.jobstream.serialization.JacksonJobSerializer;
import io.github.pandeyayushk.jobstream.testutil.RedisTestSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.RedisClient;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.util.Optional;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.*;

class JobCommandIntegrationTest {

    private static final String REDIS_URI = io.github.pandeyayushk.jobstream.testutil.RedisTestSupport.redisUri();

    private RedisClient client;
    private JobRepository jobRepository;
    private RedisJobQueue queue;

    private PrintStream originalOut;
    private PrintStream originalErr;

    private ByteArrayOutputStream output;
    private ByteArrayOutputStream errorOutput;
    private final String uniqueQueue = "job-command-" + UUID.randomUUID();
    private final List<SubmittedJob> submittedJobs = new ArrayList<>();
    private boolean defaultQueueWasRegistered;
    private long defaultQueueDepthBefore;

    @BeforeEach
    void setUp() {
        client = RedisClient.create(REDIS_URI);

        JacksonJobSerializer serializer = new JacksonJobSerializer();

        jobRepository = new io.github.pandeyayushk.jobstream.persistence.RedisJobRepository(
                client,
                serializer
        );

        queue = new RedisJobQueue(client);

        defaultQueueWasRegistered = client.sismember("jobstream:queues", "default");
        defaultQueueDepthBefore = queue.size("default");

        originalOut = System.out;
        originalErr = System.err;

        output = new ByteArrayOutputStream();
        errorOutput = new ByteArrayOutputStream();

        System.setOut(new PrintStream(output));
        System.setErr(new PrintStream(errorOutput));
    }

    @AfterEach
    void tearDown() {
        System.setOut(originalOut);
        System.setErr(originalErr);

        for (SubmittedJob submitted : submittedJobs) {
            JobId id = JobId.fromString(submitted.id());
            String rawId = id.toString();
            String member = client.hget(RedisPriorityQueueStore.membersKey(submitted.queue()), rawId);
            if (member != null) {
                client.zrem(RedisPriorityQueueStore.queueKey(submitted.queue()), member);
                client.hdel(RedisPriorityQueueStore.membersKey(submitted.queue()), rawId);
            }
            client.zrem("jobstream:schedule:delayed", rawId);
            client.hdel("jobstream:schedule:targets", rawId);
            jobRepository.delete(id);
        }
        client.srem("jobstream:queues", uniqueQueue);
        client.del(RedisPriorityQueueStore.queueKey(uniqueQueue),
                RedisPriorityQueueStore.membersKey(uniqueQueue),
                RedisPriorityQueueStore.sequenceKey(uniqueQueue),
                RedisPriorityQueueStore.legacyKey(uniqueQueue));
        if (!defaultQueueWasRegistered && defaultQueueDepthBefore == 0 && submittedJobs.stream()
                .anyMatch(submitted -> submitted.queue().equals("default"))) {
            client.srem("jobstream:queues", "default");
        }
        client.close();
    }

    @Test
    void submitsJobSuccessfully() {
        JobStreamCli cli = newIsolatedCli();

        int exitCode = executeSubmit(cli,
                "job",
                "submit",
                "--type", "email:send",
                "--payload", "{\"to\":\"dev@example.com\"}"
        );

        assertEquals(0, exitCode);

        String result = output.toString();

        assertTrue(result.contains("Job submitted successfully."));
        assertTrue(result.contains("Queue: default"));
        assertTrue(result.contains("Job ID:"));

        String jobId = extractJobId(result);

        Optional<Job> storedJob =
                jobRepository.findById(
                        io.github.pandeyayushk.jobstream.job.JobId.fromString(jobId)
                );

        assertTrue(storedJob.isPresent());

        Job job = storedJob.orElseThrow();

        assertEquals("email:send", job.type());
        assertEquals("QUEUED", job.status().name());
        assertEquals(0, job.priority());
        assertTrue(job.scheduledAt().isEmpty());
        assertTrue(output.toString().contains("Submission mode: immediate"));
        assertTrue(output.toString().contains("Priority: 0"));

        assertEquals(defaultQueueDepthBefore + 1, queue.size("default"));

        cli.context().close();
    }

    @Test
    void submitsJobToSpecifiedQueue() {
        JobStreamCli cli = newIsolatedCli();

        int exitCode = executeSubmit(cli,
                "job",
                "submit",
                "--type", "email:send",
                "--payload", "{\"to\":\"dev@example.com\"}",
                "--queue", uniqueQueue
        );

        assertEquals(0, exitCode);

        String result = output.toString();

        assertTrue(result.contains("Job submitted successfully."));
        assertTrue(result.contains("Queue: " + uniqueQueue));

        assertEquals(1L, queue.size(uniqueQueue));

        cli.context().close();
    }

    @Test
    void statusDisplaysStoredJob() {
        JobStreamCli cli = newIsolatedCli();

        int submitExitCode = executeSubmit(cli,
                "job",
                "submit",
                "--type", "email:send",
                "--payload", "{\"to\":\"dev@example.com\"}"
        );

        assertEquals(0, submitExitCode);

        String submitOutput = output.toString();
        String jobId = extractJobId(submitOutput);

        output.reset();
        errorOutput.reset();

        int statusExitCode = JobStreamCli.createCommandLine(cli).execute(
                "job",
                "status",
                jobId
        );

        assertEquals(0, statusExitCode);

        String statusOutput = output.toString();

        assertTrue(statusOutput.contains("Job ID: " + jobId));
        assertTrue(statusOutput.contains("Type: email:send"));
        assertTrue(statusOutput.contains("Status: QUEUED"));
        assertTrue(statusOutput.contains("Retry count:"));
        assertTrue(statusOutput.contains("Max retries:"));

        cli.context().close();
    }

    @Test
    void submitsWithPriorityAndDelayedModeWithoutPrintingPayload() {
        JobStreamCli cli = newIsolatedCli();
        int exitCode = executeSubmit(cli,
                "job", "submit", "--type", "email:send", "--payload", "{\"secret\":\"private-value\"}",
                "--queue", uniqueQueue, "--priority", "-12", "--delay-ms", "60000");

        assertEquals(0, exitCode);
        String result = output.toString();
        assertTrue(result.contains("Type: email:send"));
        assertTrue(result.contains("Queue: " + uniqueQueue));
        assertTrue(result.contains("Priority: -12"));
        assertTrue(result.contains("Submission mode: delayed"));
        assertTrue(result.contains("Scheduled execution time:"));
        assertFalse(result.contains("private-value"));
        Job submitted = jobRepository.findById(JobId.fromString(extractJobId(result))).orElseThrow();
        assertEquals(JobStatus.PENDING, submitted.status());
        assertEquals(-12, submitted.priority());
        assertTrue(submitted.scheduledAt().isPresent());
        assertEquals(0, queue.size(uniqueQueue));
    }

    @Test
    void zeroDelayUsesImmediatePathAndPersistsPositivePriority() {
        JobStreamCli cli = newIsolatedCli();
        int exitCode = executeSubmit(cli,
                "job", "submit", "--type", "task", "--payload", "{}", "--queue", uniqueQueue,
                "--priority", "2147483647", "--delay-ms", "0");

        assertEquals(0, exitCode);
        String result = output.toString();
        assertTrue(result.contains("Priority: 2147483647"));
        assertTrue(result.contains("Submission mode: immediate"));
        assertFalse(result.contains("Scheduled execution time:"));
        Job submitted = jobRepository.findById(JobId.fromString(extractJobId(result))).orElseThrow();
        assertEquals(JobStatus.QUEUED, submitted.status());
        assertEquals(Integer.MAX_VALUE, submitted.priority());
        assertTrue(submitted.scheduledAt().isEmpty());
        assertEquals(1, queue.size(uniqueQueue));
    }

    @Test
    void rejectsNegativeDelayAndMalformedOrOutOfRangeNumericOptions() {
        JobStreamCli cli = newIsolatedCli();
        for (String[] args : List.of(
                new String[]{"--delay-ms", "-1"},
                new String[]{"--priority", "nope"},
                new String[]{"--priority", "2147483648"},
                new String[]{"--delay-ms", "nope"},
                new String[]{"--delay-ms", "9223372036854775807"})) {
            output.reset();
            errorOutput.reset();
            List<String> command = new ArrayList<>(List.of("job", "submit", "--type", "task", "--payload", "{}"));
            command.add("--queue");
            command.add(uniqueQueue);
            command.addAll(List.of(args));
            assertNotEquals(0, JobStreamCli.createCommandLine(cli).execute(command.toArray(String[]::new)));
        }
        assertTrue(submittedJobs.isEmpty());
        assertEquals(0, queue.size(uniqueQueue));
    }

    @Test
    void submitHelpDocumentsPriorityAndDelayOptions() {
        JobStreamCli cli = newIsolatedCli();
        int exitCode = JobStreamCli.createCommandLine(cli).execute("job", "submit", "--help");
        assertEquals(0, exitCode);
        assertTrue(output.toString().contains("--priority"));
        assertTrue(output.toString().contains("--delay-ms"));
    }

    @Test
    void rejectsInvalidJsonPayload() {
        JobStreamCli cli = newIsolatedCli();

        int exitCode = JobStreamCli.createCommandLine(cli).execute(
                "job",
                "submit",
                "--type", "email:send",
                "--payload", "{invalid-json"
        );

        assertNotEquals(0, exitCode);

        String combinedOutput =
                output.toString() + errorOutput.toString();

        assertTrue(
                combinedOutput.contains("Invalid JSON payload")
                        || combinedOutput.contains("Invalid")
        );

        cli.context().close();
    }

    @Test
    void rejectsMissingJobType() {
        JobStreamCli cli = newIsolatedCli();

        int exitCode = JobStreamCli.createCommandLine(cli).execute(
                "job",
                "submit",
                "--payload", "{\"to\":\"dev@example.com\"}"
        );

        assertNotEquals(0, exitCode);

        cli.context().close();
    }

    @Test
    void rejectsMissingPayload() {
        JobStreamCli cli = newIsolatedCli();

        int exitCode = JobStreamCli.createCommandLine(cli).execute(
                "job",
                "submit",
                "--type", "email:send"
        );

        assertNotEquals(0, exitCode);

        cli.context().close();
    }

    @Test
    void rejectsUnknownJobId() {
        JobStreamCli cli = newIsolatedCli();

        String unknownJobId =
                "00000000-0000-0000-0000-000000000001";

        int exitCode = JobStreamCli.createCommandLine(cli).execute(
                "job",
                "status",
                unknownJobId
        );

        assertNotEquals(0, exitCode);

        String combinedOutput =
                output.toString() + errorOutput.toString();

        assertTrue(
                combinedOutput.contains("Job not found")
                        || combinedOutput.contains("not found")
        );

        cli.context().close();
    }

    @Test
    void rejectsInvalidJobId() {
        JobStreamCli cli = newIsolatedCli();

        int exitCode = JobStreamCli.createCommandLine(cli).execute(
                "job",
                "status",
                "not-a-valid-job-id"
        );

        assertNotEquals(0, exitCode);

        cli.context().close();
    }

    private String extractJobId(String output) {
        Pattern pattern =
                Pattern.compile(
                        "Job ID:\\s+([0-9a-fA-F-]{36})"
                );

        Matcher matcher = pattern.matcher(output);

        assertTrue(
                matcher.find(),
                "Expected output to contain a valid Job ID: " + output
        );

        return matcher.group(1);
    }

    private JobStreamCli newIsolatedCli() {
        JobStreamCli cli = new JobStreamCli(RedisTestSupport.cliEnvironment());
        assertEquals(RedisTestSupport.redisHost(), cli.getHost(), "CLI must use the disposable test Redis host");
        assertEquals(RedisTestSupport.redisPort(), cli.getPort(), "CLI must use the disposable test Redis port");
        return cli;
    }

    private int executeSubmit(JobStreamCli cli, String... args) {
        int exitCode = JobStreamCli.createCommandLine(cli).execute(args);
        Matcher matcher = Pattern.compile("Job ID:\\s+([0-9a-fA-F-]{36})").matcher(output.toString());
        if (matcher.find()) {
            Matcher queueMatcher = Pattern.compile("Queue:\\s+([^\\r\\n]+)").matcher(output.toString());
            if (queueMatcher.find()) submittedJobs.add(new SubmittedJob(matcher.group(1), queueMatcher.group(1)));
        }
        return exitCode;
    }

    private record SubmittedJob(String id, String queue) { }
}
