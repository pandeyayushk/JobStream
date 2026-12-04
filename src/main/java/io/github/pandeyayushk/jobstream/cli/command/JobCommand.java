package io.github.pandeyayushk.jobstream.cli.command;

import io.github.pandeyayushk.jobstream.cli.CliContext;
import io.github.pandeyayushk.jobstream.cli.JobStreamCli;
import io.github.pandeyayushk.jobstream.job.Job;
import io.github.pandeyayushk.jobstream.job.JobId;
import io.github.pandeyayushk.jobstream.payload.Payload;
import io.github.pandeyayushk.jobstream.persistence.JobRepository;
import io.github.pandeyayushk.jobstream.queue.QueueCoordinator;
import io.github.pandeyayushk.jobstream.serialization.JacksonJsonCodec;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;
import picocli.CommandLine.ParentCommand;

import java.util.Map;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.Callable;

@Command(
        name = "job",
        description = "Manage JobStream jobs.",
        mixinStandardHelpOptions = true,
        subcommands = {
                JobCommand.SubmitCommand.class,
                JobCommand.StatusCommand.class
        }
)
public final class JobCommand implements Runnable {

    @ParentCommand
    private JobStreamCli root;

    CliContext context() {
        return root.context();
    }

    @Override
    public void run() {
        System.out.println(
                "Use 'jobstream job --help' for available commands."
        );
    }

    @Command(
            name = "submit",
            description = "Submit a new job.",
            mixinStandardHelpOptions = true
    )
    public static final class SubmitCommand
            implements Callable<Integer> {

        @ParentCommand
        private JobCommand parent;

        @Option(
                names = "--type",
                required = true,
                description = "Job type."
        )
        private String type;

        @Option(names = "--payload", description = "Job payload as JSON object (mutually exclusive with --payload-file).")
        private String payloadJson;

        @Option(names = "--payload-file", description = "UTF-8 JSON payload file (mutually exclusive with --payload).")
        private Path payloadFile;

        @Option(
                names = "--queue",
                defaultValue = "default",
                description = "Target queue."
        )
        private String queueName;

        @Option(
                names = "--priority",
                defaultValue = "0",
                description = "Numeric Job priority (higher values run first)."
        )
        private Integer priority;

        @Option(
                names = "--delay-ms",
                defaultValue = "0",
                description = "Delay before execution in milliseconds; zero submits immediately."
        )
        private Long delayMillis;

        @Override
        public Integer call() {
            Map<String, Object> payloadMap = parsePayload(resolvePayloadJson(payloadJson, payloadFile));

            if (delayMillis < 0) {
                throw new IllegalArgumentException("--delay-ms cannot be negative");
            }

            Payload payload = Payload.of(payloadMap);
            Job job = Job.create(type, payload).withPriority(priority);

            QueueCoordinator queueCoordinator =
                    parent.context().queueCoordinator();

            boolean delayed = delayMillis > 0;
            Job persisted = delayed
                    ? queueCoordinator.submitDelayed(job, queueName, Duration.ofMillis(delayMillis))
                    : queueCoordinator.submit(job, queueName);

            System.out.println("Job submitted successfully.");
            System.out.println("Job ID: " + persisted.id());
            System.out.println("Type: " + persisted.type());
            System.out.println("Queue: " + queueName);
            System.out.println("Priority: " + persisted.priority());
            System.out.println("Submission mode: " + (delayed ? "delayed" : "immediate"));
            if (delayed) {
                System.out.println("Scheduled execution time: " + persisted.scheduledAt().orElseThrow());
            }

            return 0;
        }

        static String resolvePayloadJson(String json, Path file) {
            if ((json == null) == (file == null)) {
                throw new IllegalArgumentException("Specify exactly one of --payload or --payload-file.");
            }
            if (file == null) return json;
            try {
                return Files.readString(file, StandardCharsets.UTF_8);
            } catch (IOException failure) {
                throw new IllegalArgumentException("Unable to read JSON payload file: " + file, failure);
            }
        }

        static Map<String, Object> parsePayload(String json) {
            try {
                return JacksonJsonCodec.shared().decodeObject(json);
            } catch (Exception e) {
                throw new IllegalArgumentException(
                        "Invalid JSON payload: " + e.getMessage(),
                        e
                );
            }
        }
    }

    @Command(
            name = "status",
            description = "Show the status of a job.",
            mixinStandardHelpOptions = true
    )
    public static final class StatusCommand
            implements Callable<Integer> {

        @ParentCommand
        private JobCommand parent;

        @Parameters(
                index = "0",
                description = "Job ID."
        )
        private String jobId;

        @Override
        public Integer call() {
            JobRepository jobRepository =
                    parent.context().jobRepository();

            JobId id;

            try {
                id = JobId.fromString(jobId);
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException(
                        "Invalid job ID: " + jobId,
                        e
                );
            }

            Job job = jobRepository.findById(id)
                    .orElseThrow(() ->
                            new IllegalArgumentException(
                                    "Job not found: " + jobId
                            )
                    );

            System.out.println("Job ID: " + job.id());
            System.out.println("Type: " + job.type());
            System.out.println("Status: " + job.status());
            System.out.println("Retry count: " + job.retryCount());
            System.out.println("Max retries: " + job.maxRetries());
            System.out.println("Created: " + job.createdAt());
            System.out.println("Updated: " + job.updatedAt());

            job.lastErrorReason().ifPresent(
                    reason ->
                            System.out.println(
                                    "Last error: " + reason
                            )
            );

            job.lastFailedAt().ifPresent(
                    failedAt ->
                            System.out.println(
                                    "Last failed: " + failedAt
                            )
            );

            return 0;
        }
    }
}
