package io.github.pandeyayushk.jobstream.cli;

import io.github.pandeyayushk.jobstream.config.RuntimeConfig;
import io.github.pandeyayushk.jobstream.config.RuntimeConfigLoader;
import io.github.pandeyayushk.jobstream.executor.JobExecutorRegistration;
import io.github.pandeyayushk.jobstream.executor.JobInputField;
import io.github.pandeyayushk.jobstream.executor.JobInputType;
import io.github.pandeyayushk.jobstream.executor.JobTypeDefinition;
import io.github.pandeyayushk.jobstream.job.Job;
import io.github.pandeyayushk.jobstream.job.JobId;
import io.github.pandeyayushk.jobstream.persistence.JobRepository;
import io.github.pandeyayushk.jobstream.payload.Payload;
import io.github.pandeyayushk.jobstream.queue.JobQueue;
import io.github.pandeyayushk.jobstream.retry.DeadLetterQueue;
import io.github.pandeyayushk.jobstream.runtime.WorkerProcessComposition;
import io.github.pandeyayushk.jobstream.schedule.SchedulerProcessComposition;
import io.github.pandeyayushk.jobstream.schedule.SchedulerRuntime;
import io.github.pandeyayushk.jobstream.serialization.JacksonJsonCodec;
import io.github.pandeyayushk.jobstream.worker.WorkerInfo;
import io.github.pandeyayushk.jobstream.worker.WorkerId;
import io.github.pandeyayushk.jobstream.worker.WorkerRuntime;
import picocli.CommandLine;
import io.github.pandeyayushk.jobstream.cli.command.DlqCommand;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.PrintStream;
import java.io.PrintWriter;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

/** Menu-driven terminal front end that retains the original one-line command shortcuts. */
public final class InteractiveShell implements AutoCloseable {
    private static final String DEFAULT_QUEUE = "default";

    private final JobStreamCli root;
    private final BufferedReader input;
    private final PrintStream output;
    private final CommandLine commandLine;
    private final List<ManagedWorker> managedWorkers = new ArrayList<>();
    private final RuntimeFactory runtimeFactory;
    private final SubmissionActions submissionActions;
    private final AtomicBoolean closed = new AtomicBoolean();
    private ManagedRuntime managedScheduler;
    private final boolean colorsEnabled;

    public InteractiveShell(JobStreamCli root) {
        this(root, new BufferedReader(new java.io.InputStreamReader(System.in)), System.out);
    }

    InteractiveShell(JobStreamCli root, BufferedReader input, PrintStream output) {
        this(root, input, output, new RedisRuntimeFactory(), new RedisSubmissionActions(root));
    }

    InteractiveShell(JobStreamCli root, BufferedReader input, PrintStream output, RuntimeFactory runtimeFactory) {
        this(root, input, output, runtimeFactory, new RedisSubmissionActions(root));
    }

    InteractiveShell(JobStreamCli root, BufferedReader input, PrintStream output, RuntimeFactory runtimeFactory,
                     SubmissionActions submissionActions) {
        this.root = root;
        this.input = input;
        this.output = output;
        this.runtimeFactory = runtimeFactory;
        this.submissionActions = submissionActions;
        this.commandLine = JobStreamCli.createCommandLine(root);
        this.commandLine.setOut(new PrintWriter(output, true));
        this.commandLine.setErr(new PrintWriter(output, true));
        this.colorsEnabled = System.console() != null && System.getenv("NO_COLOR") == null;
    }

    /** Runs the shell and closes only the runtimes and Redis context owned by this shell. */
    public void run() {
        Thread shutdownHook = new Thread(this::close, "jobstream-shell-shutdown");
        boolean hookRegistered = false;
        try {
            Runtime.getRuntime().addShutdownHook(shutdownHook);
            hookRegistered = true;
        } catch (IllegalStateException shuttingDown) {
            // JVM shutdown has already begun; the hook currently being run owns cleanup.
        }
        try {
            printBanner();
            printConnectionStatus();
            output.println("Type a menu number or use a command shortcut.");
            output.println("Type 'help' to see available commands.");
            String line;
            while (!closed.get()) {
                printMainMenu();
                output.print("js> ");
                output.flush();
                try {
                    line = input.readLine();
                } catch (IOException e) {
                    output.println();
                    output.println("Input ended; closing shell.");
                    break;
                }
                if (line == null || !executeLine(line)) break;
            }
        } finally {
            if (hookRegistered) {
                try { Runtime.getRuntime().removeShutdownHook(shutdownHook); }
                catch (IllegalStateException shuttingDown) { /* hook owns cleanup */ }
            }
            close();
        }
    }

    private void printBanner() {
        line("========================================");
        line("               JOBSTREAM");
        line("          Distributed Job Queue");
        line("========================================");
    }

    private void printConnectionStatus() {
        try {
            root.context().jobQueue().size(DEFAULT_QUEUE);
            line("Connection: Connected");
            line("Connected to Redis at " + root.getHost() + ":" + root.getPort());
        } catch (RuntimeException failure) {
            line("Connection: Disconnected (" + CliExecutionExceptionHandler.userMessage(failure) + ")");
        }
        line("Redis: " + root.getHost() + ":" + root.getPort());
    }

    private void printMainMenu() {
        line("");
        line(color("JOBSTREAM MENU", "\u001b[1;36m"));
        line("  1. Manage Services");
        line("  2. Submit a Job");
        line("  3. Check Job Status");
        line("  4. Inspect Queues");
        line("  5. View Active Workers");
        line("  6. Dead Letter Queue");
        line("  7. Configuration and Help");
        line("  0. Exit");
    }

    /** Executes a shortcut or one menu selection. Returns false when the shell should exit. */
    boolean executeLine(String line) {
        String trimmed = line.trim();
        if (trimmed.isEmpty()) return true;
        String command = firstToken(trimmed).toLowerCase();
        if (command.equals("exit") || command.equals("quit") || command.equals("0")) {
            line("Goodbye.");
            return false;
        }
        if (command.matches("\\d+")) {
            int selection;
            try { selection = Integer.parseInt(command); }
            catch (NumberFormatException tooLarge) { line("Invalid menu selection."); return true; }
            if (selection < 0 || selection > 7) line("Invalid menu selection; choose 0 to 7.");
            else runMenuSelection(selection);
            return true;
        }
        if (command.equals("help")) {
            printHelp();
            return true;
        }
        if (command.equals("clear")) {
            clearScreen();
            return true;
        }

        try {
            List<String> args = toPicocliArguments(trimmed);
            if (args == null) return true;
            if (command.equals("queue") && tokenize(trimmed).size() == 2) {
                executeCommand(args);
                executeCommand(List.of("queue", "peek", args.get(2)));
                return true;
            }
            preparePurgeInput(args);
            executeCommand(args);
        } catch (IllegalArgumentException e) {
            line("Error: " + e.getMessage());
        } catch (RuntimeException e) {
            line("Error: " + CliExecutionExceptionHandler.userMessage(e));
        }
        return true;
    }

    private void runMenuSelection(int selection) {
        try {
            switch (selection) {
                case 1 -> serviceMenu();
                case 2 -> submitWizard();
                case 3 -> inspectJobPrompt();
                case 4 -> inspectQueuePrompt();
                case 5 -> listWorkers();
                case 6 -> deadLetterMenu();
                case 7 -> printConfigurationHelp();
                default -> line("Invalid menu selection.");
            }
        } catch (RuntimeException failure) {
            line("Operation failed: " + CliExecutionExceptionHandler.userMessage(failure));
        }
    }

    private void serviceMenu() {
        while (true) {
            line("");
            line(color("SERVICE MANAGEMENT", "\u001b[1;36m"));
            line("  1. Start Scheduler");
            line("  2. Stop Scheduler");
            line("  3. Start Worker");
            line("  4. Stop Worker");
            line("  5. View running services");
            line("  0. Return to main menu");
            String choice = prompt("service> ");
            if (choice == null || choice.equals("0")) return;
            switch (choice) {
                case "1" -> startScheduler();
                case "2" -> stopScheduler();
                case "3" -> startWorkerPrompt();
                case "4" -> stopWorkerPrompt();
                case "5" -> listServices();
                default -> line("Choose a number from 0 to 5.");
            }
        }
    }

    private void startScheduler() {
        if (managedScheduler != null) {
            ServiceState state = managedScheduler.state();
            if (state == ServiceState.RUNNING || state == ServiceState.STOPPING) {
                line("This shell already manages a Scheduler runtime (" + state + ").");
                return;
            }
            managedScheduler = null;
        }
        try {
            RuntimeConfig config = root.runtimeConfig();
            managedScheduler = runtimeFactory.startScheduler(config);
            line("Scheduler started (poll interval " + config.scheduler().pollInterval().toMillis()
                    + " ms, batch " + config.scheduler().batchSize() + ").");
        } catch (RuntimeException failure) {
            line("Scheduler failed to start: " + CliExecutionExceptionHandler.userMessage(failure));
        } catch (Error fatal) {
            throw fatal;
        }
    }

    private void stopScheduler() {
        if (managedScheduler == null) {
            line("No Scheduler was started by this shell.");
            return;
        }
        ManagedRuntime stopping = managedScheduler;
        try {
            stopping.close();
            if (stopping.state() == ServiceState.STOPPED) {
                managedScheduler = null;
                line("Scheduler stopped.");
            } else if (stopping.state() == ServiceState.FAILED) {
                line("Scheduler terminated after a runtime failure.");
            } else {
                line("Scheduler shutdown is still in progress.");
            }
        } catch (RuntimeException failure) {
            line("Scheduler shutdown reported: " + CliExecutionExceptionHandler.userMessage(failure));
        }
    }

    private void startWorkerPrompt() {
        String queue = prompt("Queue [default]: ");
        if (queue == null) return;
        if (queue.isBlank()) queue = DEFAULT_QUEUE;
        String concurrencyText = prompt("Concurrency [4]: ");
        if (concurrencyText == null) return;
        int concurrency = concurrencyText.isBlank() ? 4 : parsePositiveInt(concurrencyText, "Concurrency");
        startWorker(queue, concurrency);
    }

    private void startWorker(String queue, int concurrency) {
        managedWorkers.removeIf(worker -> worker.runtime().state() == ServiceState.STOPPED
                || worker.runtime().state() == ServiceState.FAILED);
        Map<String, String> overrides = Map.of(
                RuntimeConfigLoader.WORKER_QUEUE, queue,
                RuntimeConfigLoader.WORKER_CONCURRENCY, Integer.toString(concurrency));
        try {
            RuntimeConfig config = root.runtimeConfig(overrides);
            ManagedWorker worker = runtimeFactory.startWorker(config, queue, concurrency);
            managedWorkers.add(worker);
            line("Worker started (id: " + worker.workerId() + ", queue: " + queue
                    + ", concurrency: " + concurrency + ").");
        } catch (RuntimeException failure) {
            line("Worker failed to start: " + CliExecutionExceptionHandler.userMessage(failure));
            if (failure.getMessage() != null && failure.getMessage().contains("No JobExecutorProvider")) {
                line("Install an application provider plugin in plugins\\ and include its ServiceLoader descriptor.");
            }
        } catch (Error fatal) {
            throw fatal;
        }
    }

    private void stopWorkerPrompt() {
        if (managedWorkers.isEmpty()) {
            line("No Workers were started by this shell.");
            return;
        }
        listManagedWorkers();
        String value = prompt("Worker number to stop (blank cancels): ");
        if (value == null || value.isBlank()) return;
        int index = parsePositiveInt(value, "Worker selection") - 1;
        if (index < 0 || index >= managedWorkers.size()) {
            line("No shell-managed Worker has that number.");
            return;
        }
        stopWorker(managedWorkers.get(index));
    }

    private void stopWorker(ManagedWorker worker) {
        try {
            worker.runtime().close();
            managedWorkers.remove(worker);
            line("Worker " + worker.workerId() + " stopped.");
        } catch (RuntimeException failure) {
            line("Worker " + worker.workerId() + " shutdown reported: "
                    + CliExecutionExceptionHandler.userMessage(failure));
        }
    }

    private void listServices() {
        line("Shell-managed runtimes:");
        if (managedScheduler == null && managedWorkers.isEmpty()) line("  None.");
        if (managedScheduler != null) line("  Scheduler: " + managedScheduler.state() + " (this shell)");
        for (ManagedWorker worker : managedWorkers) {
            line("  Worker " + worker.workerId() + ": " + worker.runtime().state()
                    + " queue=" + worker.queue() + ", concurrency=" + worker.concurrency() + " (this shell)");
        }
        line("Registered Workers:");
        try { listWorkers(); }
        catch (RuntimeException failure) {
            line("Registered Worker inspection failed: " + CliExecutionExceptionHandler.userMessage(failure));
        }
    }

    private void listManagedWorkers() {
        for (int i = 0; i < managedWorkers.size(); i++) {
            ManagedWorker worker = managedWorkers.get(i);
            line((i + 1) + ". Worker " + worker.workerId() + " — queue=" + worker.queue()
                    + ", concurrency=" + worker.concurrency() + " [this shell]");
        }
    }

    private void listWorkers() {
        List<WorkerInfo> workers = root.context().workerRegistry().listActiveWorkers();
        if (workers.isEmpty()) {
            line("No registered workers.");
            return;
        }
        line("WORKER ID                                  STATUS      STARTED AT");
        for (WorkerInfo worker : workers) {
            Optional<ManagedWorker> local = managedWorkers.stream()
                    .filter(candidate -> candidate.workerId().equals(worker.workerId())).findFirst();
            String owner = local.isPresent() ? " [this shell; queue=" + local.get().queue()
                    + ", concurrency=" + local.get().concurrency() + "]" : " [external]";
            line(worker.workerId() + "  " + worker.status() + "  " + worker.startedAt() + owner);
        }
    }

    private void submitWizard() {
        List<JobExecutorRegistration> registrations;
        try {
            registrations = submissionActions.discover();
        } catch (RuntimeException discoveryFailure) {
            registrations = List.of();
            if (discoveryFailure.getMessage() == null || !discoveryFailure.getMessage().contains("No JobExecutorProvider")) {
                line("Executor provider discovery failed (" + discoveryFailure.getClass().getSimpleName() + ").");
            }
        }

        if (registrations.isEmpty()) {
            line("No application Job types were discovered. Install a JobExecutorProvider plugin to enable Workers.");
        }
        JobTypeSelection selection = selectRegistration(registrations);
        if (selection.outcome() == SelectionOutcome.CANCELLED) return;
        String type;
        Map<String, Object> payload;
        if (selection.outcome() == SelectionOutcome.RAW_JSON) {
            type = prompt("Job type (blank cancels): ");
            if (type == null || type.isBlank()) return;
            payload = promptRawPayload();
            if (payload == null) return;
        } else {
            JobExecutorRegistration selected = selection.registration();
            type = selected.jobType();
            Optional<JobTypeDefinition> definition = selected.inputDefinition();
            if (definition.isPresent()) {
                payload = promptFields(definition.get());
                if (payload == null) return;
            } else {
                line("This Job type has no input form metadata; enter a raw JSON object.");
                payload = promptRawPayload();
                if (payload == null) return;
            }
        }

        String queue = prompt("Target queue [default]: ");
        if (queue == null) return;
        if (queue.isBlank()) queue = DEFAULT_QUEUE;
        String priorityText = prompt("Priority [0]: ");
        if (priorityText == null) return;
        int priority;
        try { priority = priorityText.isBlank() ? 0 : Integer.parseInt(priorityText); }
        catch (NumberFormatException invalid) { line("Priority must be a signed 32-bit integer."); return; }
        String delayText = prompt("Delay in milliseconds (blank or 0 means immediate): ");
        if (delayText == null) return;
        long delay;
        try { delay = delayText.isBlank() ? 0 : Long.parseLong(delayText); }
        catch (NumberFormatException invalid) { line("Delay must be a whole number of milliseconds."); return; }
        if (delay < 0) { line("Delay cannot be negative."); return; }

        String json = JacksonJsonCodec.shared().encode(payload);
        line("");
        line("Submission preview");
        line("  Type: " + type);
        line("  Queue: " + queue);
        line("  Priority: " + priority);
        line("  Mode: " + (delay == 0 ? "immediate" : "delayed by " + delay + " ms"));
        line("  Payload: " + json);
        String confirmation = prompt("Submit this Job? [y/N]: ");
        if (confirmation == null || !(confirmation.equalsIgnoreCase("y") || confirmation.equalsIgnoreCase("yes"))) {
            line("Submission cancelled.");
            return;
        }
        Job job = Job.create(type, Payload.of(payload)).withPriority(priority);
        Job persisted = submissionActions.submit(job, queue, Duration.ofMillis(delay));
        line("Job submitted successfully.");
        line("Job ID: " + persisted.id());
        line("Status: " + persisted.status());
    }

    private JobTypeSelection selectRegistration(List<JobExecutorRegistration> registrations) {
        if (!registrations.isEmpty()) {
            line("Available Job types:");
            for (int i = 0; i < registrations.size(); i++) {
                JobExecutorRegistration registration = registrations.get(i);
                JobTypeDefinition definition = registration.inputDefinition().orElse(null);
                line("  " + (i + 1) + ". " + registration.jobType()
                        + (definition == null ? "" : " - " + definition.displayName()
                        + (definition.description().isBlank() ? "" : " - " + definition.description())));
            }
        }
        while (true) {
            String choice = prompt(registrations.isEmpty()
                    ? "Choose M for manual Job type and JSON, or Q to cancel: "
                    : "Select a type number, R for raw JSON, or Q to cancel: ");
            JobTypeSelection selection = selectionFor(choice, registrations);
            if (selection.outcome() != SelectionOutcome.INVALID) return selection;
            line("Invalid Job type selection. Choose a listed number, R for raw JSON, or Q to cancel.");
        }
    }

    static JobTypeSelection selectionFor(String choice, List<JobExecutorRegistration> registrations) {
        if (choice == null || choice.isBlank() || choice.equalsIgnoreCase("q")) {
            return new JobTypeSelection(SelectionOutcome.CANCELLED, null);
        }
        if ((!registrations.isEmpty() && choice.equalsIgnoreCase("r"))
                || (registrations.isEmpty() && choice.equalsIgnoreCase("m"))) {
            return new JobTypeSelection(SelectionOutcome.RAW_JSON, null);
        }
        int index;
        try { index = Integer.parseInt(choice) - 1; }
        catch (NumberFormatException invalid) {
            return new JobTypeSelection(SelectionOutcome.INVALID, null);
        }
        if (index < 0 || index >= registrations.size()) {
            return new JobTypeSelection(SelectionOutcome.INVALID, null);
        }
        return new JobTypeSelection(SelectionOutcome.REGISTERED, registrations.get(index));
    }

    private Map<String, Object> promptFields(JobTypeDefinition definition) {
        Map<String, Object> payload = new LinkedHashMap<>();
        line(definition.displayName() + (definition.description().isBlank() ? "" : ": " + definition.description()));
        for (JobInputField field : definition.fields()) {
            Object value = promptField(field);
            if (value == CANCELLED) return null;
            if (value != OMITTED) payload.put(field.key(), value);
        }
        return payload;
    }

    private static final Object CANCELLED = new Object();
    private static final Object OMITTED = new Object();

    private Object promptField(JobInputField field) {
        while (true) {
            if (!field.description().isBlank()) line(field.description());
            String suffix = field.required() ? " (required)" : " (optional)";
            if (field.defaultValue() != null) suffix += " [" + field.defaultValue() + "]";
            if (field.type() == JobInputType.CHOICE) suffix += " " + field.choices();
            String response;
            if (field.type() == JobInputType.MULTILINE) {
                line(field.label() + suffix + " (finish with a single . line):");
                StringBuilder multiline = new StringBuilder();
                while (true) {
                    String next = prompt("| ");
                    if (next == null || next.equalsIgnoreCase(":cancel")) return CANCELLED;
                    if (next.equals(".")) break;
                    if (!multiline.isEmpty()) multiline.append(System.lineSeparator());
                    multiline.append(next);
                }
                response = multiline.toString();
            } else response = prompt(field.label() + suffix + ": ");
            if (response == null || response.equalsIgnoreCase(":cancel")) return CANCELLED;
            if (response.isEmpty() && field.defaultValue() != null) response = field.defaultValue();
            if (response.isEmpty()) {
                if (field.required()) { line("A value is required. Enter :cancel to stop."); continue; }
                return OMITTED;
            }
            try { return convertFieldValue(field, response); }
            catch (IllegalArgumentException invalid) { line(invalid.getMessage()); }
        }
    }

    static Object convertFieldValue(JobInputField field, String response) {
        return switch (field.type()) {
            case TEXT, MULTILINE -> response;
            case NUMBER -> {
                try { yield new java.math.BigDecimal(response); }
                catch (NumberFormatException invalid) { throw new IllegalArgumentException("Enter a valid number."); }
            }
            case BOOLEAN -> {
                if (!response.equalsIgnoreCase("true") && !response.equalsIgnoreCase("false")) {
                    throw new IllegalArgumentException("Enter true or false.");
                }
                yield Boolean.parseBoolean(response);
            }
            case CHOICE -> {
                if (!field.choices().contains(response)) throw new IllegalArgumentException("Choose one of: " + field.choices());
                yield response;
            }
            case JSON -> {
                try { yield JacksonJsonCodec.shared().decode(response, Object.class); }
                catch (RuntimeException invalid) { throw new IllegalArgumentException("Enter valid JSON for this field."); }
            }
        };
    }

    private Map<String, Object> promptRawPayload() {
        while (true) {
            String json = prompt("JSON payload object (blank cancels): ");
            if (json == null || json.isBlank()) return null;
            try { return JacksonJsonCodec.shared().decodeObject(json); }
            catch (RuntimeException invalid) { line("Invalid JSON object: " + invalid.getMessage()); }
        }
    }

    private void inspectJobPrompt() {
        String value = prompt("Job ID (blank cancels): ");
        if (value == null || value.isBlank()) return;
        JobId id;
        try { id = JobId.fromString(value); }
        catch (IllegalArgumentException invalid) { line("Invalid Job ID."); return; }
        JobRepository repository = root.context().jobRepository();
        Job job = repository.findById(id).orElse(null);
        if (job == null) { line("Job not found."); return; }
        line("Job ID: " + job.id());
        line("Type: " + job.type());
        line("Status: " + job.status());
        line("Priority: " + job.priority());
        line("Retry count: " + job.retryCount() + "/" + job.maxRetries());
        line("Created: " + job.createdAt());
        line("Updated: " + job.updatedAt());
        job.scheduledAt().ifPresent(at -> line("Scheduled: " + at));
        job.lastErrorReason().ifPresent(reason -> line("Last error: " + reason));
    }

    private void inspectQueuePrompt() {
        List<String> queues = root.context().queueRegistry().listQueues();
        line("Registered queues: " + (queues.isEmpty() ? "(none)" : String.join(", ", queues)));
        String queue = prompt("Queue name [default]: ");
        if (queue == null) return;
        if (queue.isBlank()) queue = DEFAULT_QUEUE;
        JobQueue jobQueue = root.context().jobQueue();
        line("Queue " + queue + " size: " + jobQueue.size(queue));
        List<?> ids = jobQueue.peek(queue, 20);
        if (ids.isEmpty()) line("Queue is empty.");
        else ids.forEach(id -> line("  " + id));
    }

    private void deadLetterMenu() {
        DeadLetterQueue dlq = root.context().deadLetterQueue();
        List<Job> jobs = dlq.listDeadJobs(0, 100);
        if (jobs.isEmpty()) line("Dead letter queue is empty.");
        else for (Job job : jobs) line(job.id() + "  " + job.type() + "  retries=" + job.retryCount()
                + "  " + job.lastErrorReason().orElse(""));
        String value = prompt("Enter a Job ID to requeue, P to purge, or blank to return: ");
        if (value == null || value.isBlank()) return;
        if (value.equalsIgnoreCase("p")) {
            String confirm = prompt("Purge " + dlq.size() + " dead Job(s)? Type yes to confirm: ");
            if (confirm != null && confirm.equalsIgnoreCase("yes")) {
                dlq.purge();
                line("Dead Letter Queue purged.");
            } else line("Purge cancelled.");
            return;
        }
        JobId id;
        try { id = JobId.fromString(value); }
        catch (IllegalArgumentException invalid) { line("Invalid Job ID."); return; }
        String queue = prompt("Target queue [default]: ");
        if (queue == null) return;
        if (queue.isBlank()) queue = DEFAULT_QUEUE;
        Optional<Job> requeued = dlq.requeue(id, queue);
        if (requeued.isEmpty()) line("Job not found in the Dead Letter Queue.");
        else line("Job requeued: " + id + " -> " + queue);
    }

    private void printConfigurationHelp() {
        RuntimeConfig config = root.runtimeConfig();
        line("Redis: " + config.redis().host() + ":" + config.redis().port());
        line("Worker default: queue=" + config.worker().queueName() + ", concurrency=" + config.worker().concurrency()
                + ", shutdown deadline=" + config.worker().shutdownTimeout().toMillis() + " ms");
        line("Scheduler default: interval=" + config.scheduler().pollInterval().toMillis() + " ms, batch="
                + config.scheduler().batchSize());
        line("API default: " + config.api().bindAddress() + ":" + config.api().port());
        line("Secrets are configured through environment variables or secret files, never command-line arguments.");
        printHelp();
    }

    private void printHelp() {
        line("Command shortcuts:");
        line("  submit <type> <json>         Submit raw JSON to the default queue");
        line("  status <id>                  Show Job status and retry details");
        line("  queue [<name>]               Show queue size and queued IDs");
        line("  workers                      List active Worker registrations");
        line("  dlq                          List dead-letter Jobs");
        line("  requeue <id> [<queue>]       Requeue a dead Job");
        line("  purge                        Purge the DLQ with confirmation");
        line("  help, clear, exit            Help, clear terminal, or close shell");
        line("JSON payloads may contain spaces, nested objects, and arrays.");
    }

    private String prompt(String text) {
        output.print(text);
        output.flush();
        try { return input.readLine(); }
        catch (IOException failure) { line("Input failed; cancelling this operation."); return null; }
    }

    private static int parsePositiveInt(String value, String label) {
        try {
            int parsed = Integer.parseInt(value);
            if (parsed < 1) throw new NumberFormatException();
            return parsed;
        } catch (NumberFormatException invalid) {
            throw new IllegalArgumentException(label + " must be a positive integer.");
        }
    }

    private List<String> toPicocliArguments(String line) {
        List<String> words = tokenize(line);
        if (words.isEmpty()) return List.of();
        String command = words.get(0).toLowerCase();
        return switch (command) {
            case "submit" -> submitArguments(line, words);
            case "status" -> statusArguments(words);
            case "queue" -> queueArguments(words);
            case "workers" -> requireArity(words, 1, List.of("worker", "list"));
            case "dlq" -> requireArity(words, 1, List.of("dlq", "list"));
            case "requeue" -> requeueArguments(words);
            case "purge" -> requireArity(words, 1, List.of("dlq", "purge"));
            default -> {
                line("Unknown command: " + words.get(0) + ". Type 'help' for available commands.");
                yield null;
            }
        };
    }

    private List<String> submitArguments(String line, List<String> words) {
        if (words.size() < 3) throw new IllegalArgumentException("Usage: submit <type> <json>");
        int commandEnd = skipToken(line, skipWhitespace(line, 0));
        int typeStart = skipWhitespace(line, commandEnd);
        int typeEnd = skipToken(line, typeStart);
        String json = line.substring(skipWhitespace(line, typeEnd)).trim();
        if (json.isEmpty()) throw new IllegalArgumentException("Usage: submit <type> <json>");
        return List.of("job", "submit", "--type", line.substring(typeStart, typeEnd), "--payload", json);
    }

    private List<String> queueArguments(List<String> words) {
        if (words.size() > 2) throw new IllegalArgumentException("Usage: queue [<name>]");
        return List.of("queue", "size", words.size() == 1 ? DEFAULT_QUEUE : words.get(1));
    }

    private List<String> statusArguments(List<String> words) {
        if (words.size() != 2) throw new IllegalArgumentException("Usage: status <id>");
        return List.of("job", "status", words.get(1));
    }

    private List<String> requeueArguments(List<String> words) {
        if (words.size() < 2 || words.size() > 3) throw new IllegalArgumentException("Usage: requeue <id> [<queue>]");
        return List.of("dlq", "requeue", words.get(1), "--target-queue",
                words.size() == 3 ? words.get(2) : DEFAULT_QUEUE);
    }

    private List<String> requireArity(List<String> words, int count, List<String> args) {
        if (words.size() != count) throw new IllegalArgumentException("Unexpected arguments: "
                + String.join(" ", words.subList(1, words.size())));
        return args;
    }

    private void preparePurgeInput(List<String> args) {
        if (!args.equals(List.of("dlq", "purge"))) return;
        CommandLine dlq = commandLine.getSubcommands().get("dlq");
        DlqCommand.PurgeCommand purge = (DlqCommand.PurgeCommand) dlq.getSubcommands()
                .get("purge").getCommand();
        purge.setConfirmationInput(input);
    }

    private void executeCommand(List<String> args) {
        int exitCode = commandLine.execute(args.toArray(String[]::new));
        if (exitCode != 0) line("Command failed with exit code " + exitCode + ".");
    }

    private void clearScreen() {
        if (colorsEnabled) output.print("\u001b[2J\u001b[H");
        else for (int i = 0; i < 30; i++) output.println();
        output.flush();
    }

    private String color(String text, String code) {
        return colorsEnabled ? code + text + "\u001b[0m" : text;
    }

    private void line(String value) { output.println(value); }

    private static String firstToken(String line) {
        int start = skipWhitespace(line, 0);
        int end = skipToken(line, start);
        return end == start ? "" : line.substring(start, end);
    }

    /** Splits shell shortcuts on whitespace while respecting JSON strings and escapes. */
    static List<String> tokenize(String input) {
        List<String> tokens = new ArrayList<>();
        StringBuilder token = new StringBuilder();
        boolean inQuotes = false;
        boolean escaped = false;
        int jsonNesting = 0;
        for (int i = 0; i < input.length(); i++) {
            char c = input.charAt(i);
            if (escaped) { token.append(c); escaped = false; }
            else if (c == '\\' && inQuotes) { token.append(c); escaped = true; }
            else if (c == '"') { token.append(c); inQuotes = !inQuotes; }
            else if (!inQuotes && (c == '{' || c == '[')) { jsonNesting++; token.append(c); }
            else if (!inQuotes && (c == '}' || c == ']')) { jsonNesting--; token.append(c); }
            else if (Character.isWhitespace(c) && !inQuotes && jsonNesting <= 0) {
                if (!token.isEmpty()) { tokens.add(token.toString()); token.setLength(0); }
            } else token.append(c);
        }
        if (inQuotes) throw new IllegalArgumentException("Unclosed quotation mark.");
        if (!token.isEmpty()) tokens.add(token.toString());
        return tokens;
    }

    private static int skipWhitespace(String input, int index) {
        while (index < input.length() && Character.isWhitespace(input.charAt(index))) index++;
        return index;
    }

    private static int skipToken(String input, int index) {
        while (index < input.length() && !Character.isWhitespace(input.charAt(index))) index++;
        return index;
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) return;
        Throwable firstFailure = null;
        for (ManagedWorker worker : List.copyOf(managedWorkers)) {
            try { worker.runtime().close(); }
            catch (RuntimeException | Error failure) { if (firstFailure == null) firstFailure = failure; else firstFailure.addSuppressed(failure); }
        }
        managedWorkers.clear();
        if (managedScheduler != null) {
            try { managedScheduler.close(); }
            catch (RuntimeException | Error failure) { if (firstFailure == null) firstFailure = failure; else firstFailure.addSuppressed(failure); }
            managedScheduler = null;
        }
        try { root.close(); }
        catch (RuntimeException | Error failure) { if (firstFailure == null) firstFailure = failure; else firstFailure.addSuppressed(failure); }
        if (firstFailure instanceof Error fatal) throw fatal;
        if (firstFailure != null) line("Shell cleanup reported: " + CliExecutionExceptionHandler.userMessage(firstFailure));
    }

    enum ServiceState { STARTING, RUNNING, STOPPING, STOPPED, FAILED }

    enum SelectionOutcome { REGISTERED, RAW_JSON, CANCELLED, INVALID }

    record JobTypeSelection(SelectionOutcome outcome, JobExecutorRegistration registration) { }

    interface ManagedRuntime extends AutoCloseable {
        ServiceState state();
        @Override void close();
    }

    interface RuntimeFactory {
        ManagedRuntime startScheduler(RuntimeConfig config);
        ManagedWorker startWorker(RuntimeConfig config, String queue, int concurrency);
    }

    interface SubmissionActions {
        List<JobExecutorRegistration> discover();
        Job submit(Job job, String queue, Duration delay);
    }

    record ManagedWorker(ManagedRuntime runtime, WorkerId workerId,
                                 String queue, int concurrency) { }

    private static final class RedisRuntimeFactory implements RuntimeFactory {
        @Override
        public ManagedRuntime startScheduler(RuntimeConfig config) {
            SchedulerProcessComposition composition = SchedulerProcessComposition.open(config);
            try {
                Duration wait = SchedulerRuntime.shutdownWaitFor(config.scheduler(),
                        config.redis().connectTimeout(), config.redis().commandTimeout());
                SchedulerRuntime runtime = new SchedulerRuntime(composition, composition.poller(), config.scheduler(), wait);
                runtime.start();
                return new ManagedRuntime() {
                    @Override public ServiceState state() {
                        if (!runtime.isTerminated()) {
                            return runtime.isStopRequested() ? ServiceState.STOPPING : ServiceState.RUNNING;
                        }
                        return runtime.failed() ? ServiceState.FAILED : ServiceState.STOPPED;
                    }
                    @Override public void close() { runtime.close(); }
                };
            } catch (RuntimeException | Error failure) {
                try { composition.close(); } catch (RuntimeException | Error cleanup) { failure.addSuppressed(cleanup); }
                throw failure;
            }
        }

        @Override
        public ManagedWorker startWorker(RuntimeConfig config, String queue, int concurrency) {
            WorkerProcessComposition composition = WorkerProcessComposition.open(config);
            try {
                WorkerRuntime runtime = new WorkerRuntime(composition);
                runtime.start();
                WorkerId id = composition.workerId();
                ManagedRuntime handle = new ManagedRuntime() {
                    private volatile boolean stopped;
                    private volatile boolean failed;
                    @Override public ServiceState state() {
                        if (failed) return ServiceState.FAILED;
                        return switch (composition.worker().status()) {
                            case STARTING -> ServiceState.STARTING;
                            case RUNNING -> composition.worker().runtimeOperational()
                                    ? ServiceState.RUNNING : ServiceState.FAILED;
                            case STOPPING -> ServiceState.STOPPING;
                            case STOPPED -> ServiceState.STOPPED;
                        };
                    }
                    @Override public void close() {
                        if (stopped) return;
                        try {
                            runtime.close();
                            stopped = true;
                        } catch (RuntimeException failure) {
                            failed = true;
                            throw failure;
                        }
                    }
                };
                return new ManagedWorker(handle, id, queue, concurrency);
            } catch (RuntimeException | Error failure) {
                try { composition.close(); } catch (RuntimeException | Error cleanup) { failure.addSuppressed(cleanup); }
                throw failure;
            }
        }
    }

    private static final class RedisSubmissionActions implements SubmissionActions {
        private final JobStreamCli root;

        private RedisSubmissionActions(JobStreamCli root) {
            this.root = root;
        }

        @Override
        public List<JobExecutorRegistration> discover() {
            return WorkerProcessComposition.loadExecutorRegistrations(
                    Thread.currentThread().getContextClassLoader());
        }

        @Override
        public Job submit(Job job, String queue, Duration delay) {
            return delay.isZero()
                    ? root.context().queueCoordinator().submit(job, queue)
                    : root.context().queueCoordinator().submitDelayed(job, queue, delay);
        }
    }
}
