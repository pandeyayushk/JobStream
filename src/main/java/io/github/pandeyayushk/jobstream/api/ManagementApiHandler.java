package io.github.pandeyayushk.jobstream.api;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.github.pandeyayushk.jobstream.job.Job;
import io.github.pandeyayushk.jobstream.job.JobId;
import io.github.pandeyayushk.jobstream.payload.Payload;
import io.github.pandeyayushk.jobstream.persistence.ConcurrentJobUpdateException;
import io.github.pandeyayushk.jobstream.queue.QueueException;
import io.github.pandeyayushk.jobstream.retry.RetryException;
import io.github.pandeyayushk.jobstream.serialization.JacksonJsonCodec;
import io.github.pandeyayushk.jobstream.worker.WorkerInfo;
import redis.clients.jedis.exceptions.JedisException;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.math.BigDecimal;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.logging.Level;
import java.util.logging.Logger;

/** HTTP boundary for job, queue, worker, and dead-letter management routes. */
final class ManagementApiHandler implements HttpHandler {
    private static final Logger LOGGER = Logger.getLogger(ManagementApiHandler.class.getName());
    private static final String JSON_CONTENT_TYPE = "application/json; charset=utf-8";
    private static final int DEFAULT_DLQ_LIMIT = 50;
    private static final int MAX_DLQ_LIMIT = 100;
    private static final Set<String> SUBMISSION_FIELDS = Set.of("type", "payload", "queue", "priority");
    private static final Set<String> REQUEUE_FIELDS = Set.of("queue");

    private final ApiManagementDependencies dependencies;
    private final int maxBodyBytes;
    private final JacksonJsonCodec codec;
    private final ApiMetricsProvider metricsProvider;
    private final BearerTokenAuthenticator authenticator;

    ManagementApiHandler(
            ApiManagementDependencies dependencies,
            int maxBodyBytes,
            JacksonJsonCodec codec
    ) {
        this(dependencies, maxBodyBytes, codec, io.github.pandeyayushk.jobstream.config.ApiAuthenticationConfig.disabled());
    }

    ManagementApiHandler(
            ApiManagementDependencies dependencies,
            int maxBodyBytes,
            JacksonJsonCodec codec,
            io.github.pandeyayushk.jobstream.config.ApiAuthenticationConfig authenticationConfig
    ) {
        this.dependencies = Objects.requireNonNull(dependencies, "Management dependencies cannot be null");
        if (maxBodyBytes <= 0) throw new IllegalArgumentException("Maximum body size must be positive");
        this.maxBodyBytes = maxBodyBytes;
        this.codec = Objects.requireNonNull(codec, "JSON codec cannot be null");
        this.authenticator = new BearerTokenAuthenticator(authenticationConfig);
        this.metricsProvider = new ApiMetricsProvider(
                dependencies.jobMetrics(), dependencies.queueRegistry(), dependencies.jobQueue(),
                dependencies.workerRegistry()
        );
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
        try {
            authorizeRequest(exchange);
            dispatch(exchange);
        } catch (ApiException e) {
            sendError(exchange, e);
        } catch (RuntimeException e) {
            ApiException mapped = mapFailure(e);
            Level level = mapped.httpStatus() == 503 ? Level.WARNING
                    : mapped.httpStatus() >= 500 ? Level.SEVERE : Level.FINE;
            LOGGER.log(level, "Management API request failed ({0})", e.getClass().getSimpleName());
            sendError(exchange, mapped);
        } finally {
            exchange.close();
        }
    }

    private void dispatch(HttpExchange exchange) throws IOException {
        String path = exchange.getRequestURI().getPath();
        String method = exchange.getRequestMethod();
        if (path.equals("/metrics")) {
            requireMethod(method, "GET");
            sendJson(exchange, 200, metricsProvider.collect());
            return;
        }
        if (path.equals("/api/v1/jobs")) {
            requireMethod(method, "POST");
            submitJob(exchange);
            return;
        }
        if (path.startsWith("/api/v1/jobs/")) {
            String id = path.substring("/api/v1/jobs/".length());
            if (id.isEmpty() || id.contains("/")) throw ApiException.notFound();
            requireMethod(method, "GET");
            getJob(exchange, id);
            return;
        }
        if (path.equals("/api/v1/queues")) {
            requireMethod(method, "GET");
            listQueues(exchange);
            return;
        }
        if (path.equals("/api/v1/workers")) {
            requireMethod(method, "GET");
            listWorkers(exchange);
            return;
        }
        if (path.equals("/api/v1/dlq")) {
            requireMethod(method, "GET");
            listDeadJobs(exchange);
            return;
        }
        if (path.startsWith("/api/v1/dlq/")) {
            String remainder = path.substring("/api/v1/dlq/".length());
            String[] segments = remainder.split("/", -1);
            if (segments.length != 2 || segments[0].isEmpty() || !segments[1].equals("requeue")) {
                throw ApiException.notFound();
            }
            requireMethod(method, "POST");
            requeueDeadJob(exchange, segments[0]);
            return;
        }
        throw ApiException.notFound();
    }

    private void authorizeRequest(HttpExchange exchange) {
        String path = exchange.getRequestURI().getPath();
        String expectedMethod = expectedMethod(path);
        if (expectedMethod == null) throw ApiException.notFound();
        if (!expectedMethod.equals(exchange.getRequestMethod())) throw ApiException.methodNotAllowed();
        authenticator.authorize(exchange);
    }

    private static String expectedMethod(String path) {
        if (path.equals("/metrics")) return "GET";
        if (path.equals("/api/v1/jobs")) return "POST";
        if (path.equals("/api/v1/queues") || path.equals("/api/v1/workers")
                || path.equals("/api/v1/dlq")) return "GET";
        if (path.startsWith("/api/v1/jobs/")) {
            String id = path.substring("/api/v1/jobs/".length());
            return !id.isEmpty() && !id.contains("/") ? "GET" : null;
        }
        if (path.startsWith("/api/v1/dlq/")) {
            String[] segments = path.substring("/api/v1/dlq/".length()).split("/", -1);
            return segments.length == 2 && !segments[0].isEmpty() && segments[1].equals("requeue")
                    ? "POST" : null;
        }
        return null;
    }

    private void submitJob(HttpExchange exchange) throws IOException {
        Map<String, Object> body = readJsonObject(exchange);
        rejectUnknownFields(body, SUBMISSION_FIELDS);
        String type = requiredString(body, "type");
        String queueName = requiredString(body, "queue");
        Object payloadValue = body.get("payload");
        if (!(payloadValue instanceof Map<?, ?> rawPayload)) throw ApiException.validation();

        Map<String, Object> payloadMap = new LinkedHashMap<>();
        for (Map.Entry<?, ?> entry : rawPayload.entrySet()) {
            if (!(entry.getKey() instanceof String key) || entry.getValue() == null) {
                throw ApiException.validation();
            }
            payloadMap.put(key, entry.getValue());
        }

        Job job;
        try {
            job = Job.create(type, Payload.of(payloadMap));
            if (body.containsKey("priority")) job = job.withPriority(parsePriority(body.get("priority")));
        } catch (IllegalArgumentException | NullPointerException e) {
            throw ApiException.validation();
        }
        Job committed = dependencies.queueCoordinator().submit(job, queueName);
        exchange.getResponseHeaders().set("Location", "/api/v1/jobs/" + committed.id());
        sendJson(exchange, 201, JobView.from(committed));
    }

    private void getJob(HttpExchange exchange, String rawId) throws IOException {
        JobId id = parseJobId(rawId);
        Job job = dependencies.jobRepository().findById(id).orElseThrow(ApiException::notFound);
        sendJson(exchange, 200, JobView.from(job));
    }

    private void listQueues(HttpExchange exchange) throws IOException {
        List<QueueView> queues = new ArrayList<>();
        for (String queueName : dependencies.queueRegistry().listQueues().stream().sorted().toList()) {
            long depth = dependencies.jobQueue().size(queueName);
            queues.add(new QueueView(queueName, depth));
        }
        // Registry order is lexical; depth reads are point-in-time observations, not a transaction.
        sendJson(exchange, 200, new QueueList(queues));
    }

    private void listWorkers(HttpExchange exchange) throws IOException {
        List<WorkerView> workers = dependencies.workerRegistry().listActiveWorkers().stream()
                .map(WorkerView::from)
                .sorted((left, right) -> left.id().compareTo(right.id()))
                .toList();
        sendJson(exchange, 200, new WorkerList(workers));
    }

    private void listDeadJobs(HttpExchange exchange) throws IOException {
        Map<String, String> query = parseQuery(exchange.getRequestURI().getRawQuery());
        rejectUnknownFields(query, Set.of("offset", "limit"));
        int offset = parseBoundedInt(query.getOrDefault("offset", "0"), 0, Integer.MAX_VALUE);
        int limit = parseBoundedInt(query.getOrDefault("limit", Integer.toString(DEFAULT_DLQ_LIMIT)), 1, MAX_DLQ_LIMIT);
        List<JobView> jobs = dependencies.deadLetterQueue().listDeadJobs(offset, limit).stream()
                .map(JobView::from)
                .toList();
        sendJson(exchange, 200, new DeadJobPage(jobs, offset, limit));
    }

    private void requeueDeadJob(HttpExchange exchange, String rawId) throws IOException {
        JobId id = parseJobId(rawId);
        Map<String, Object> body = readJsonObject(exchange);
        rejectUnknownFields(body, REQUEUE_FIELDS);
        String queueName = requiredString(body, "queue");
        Optional<Job> requeued = dependencies.deadLetterQueue().requeue(id, queueName);
        if (requeued.isEmpty()) {
            Optional<Job> current = dependencies.jobRepository().findById(id);
            if (current.isEmpty()) throw ApiException.notFound();
            throw ApiException.conflict();
        }
        sendJson(exchange, 200, JobView.from(requeued.get()));
    }

    private Map<String, Object> readJsonObject(HttpExchange exchange) throws IOException {
        String contentType = exchange.getRequestHeaders().getFirst("Content-Type");
        if (contentType == null || !contentType.split(";", 2)[0].trim().equalsIgnoreCase("application/json")) {
            throw ApiException.validation();
        }
        String length = exchange.getRequestHeaders().getFirst("Content-Length");
        if (length != null) {
            try {
                if (Long.parseLong(length) > maxBodyBytes) throw ApiException.requestTooLarge();
            } catch (NumberFormatException e) {
                throw ApiException.validation();
            }
        }

        ByteArrayOutputStream bytes = new ByteArrayOutputStream(Math.min(maxBodyBytes, 8192));
        byte[] chunk = new byte[8192];
        int total = 0;
        int read;
        while ((read = exchange.getRequestBody().read(chunk, 0,
                (int) Math.min(chunk.length, (long) maxBodyBytes - total + 1))) != -1) {
            total += read;
            if (total > maxBodyBytes) throw ApiException.requestTooLarge();
            bytes.write(chunk, 0, read);
        }
        if (total == 0) throw ApiException.validation();
        try {
            String json = StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(bytes.toByteArray())).toString();
            return codec.decodeObject(json);
        } catch (CharacterCodingException | RuntimeException e) {
            throw ApiException.validation();
        }
    }

    private static void requireMethod(String actual, String expected) {
        if (!expected.equals(actual)) throw ApiException.methodNotAllowed();
    }

    private static String requiredString(Map<String, Object> values, String key) {
        Object value = values.get(key);
        if (!(value instanceof String text) || text.isBlank()) throw ApiException.validation();
        return text;
    }

    private static int parsePriority(Object value) {
        if (!(value instanceof Number number)) throw ApiException.validation();
        try {
            return new BigDecimal(number.toString()).intValueExact();
        } catch (NumberFormatException | ArithmeticException e) {
            throw ApiException.validation();
        }
    }

    private static int parseBoundedInt(String value, int minimum, int maximum) {
        try {
            int parsed = Integer.parseInt(value);
            if (parsed < minimum || parsed > maximum) throw ApiException.validation();
            return parsed;
        } catch (NumberFormatException e) {
            throw ApiException.validation();
        }
    }

    private static JobId parseJobId(String value) {
        try {
            return JobId.fromString(value);
        } catch (IllegalArgumentException e) {
            throw ApiException.validation();
        }
    }

    private static Map<String, String> parseQuery(String query) {
        Map<String, String> values = new LinkedHashMap<>();
        if (query == null || query.isEmpty()) return values;
        for (String pair : query.split("&", -1)) {
            String[] parts = pair.split("=", 2);
            String key = decodeQueryPart(parts[0]);
            String value = parts.length == 2 ? decodeQueryPart(parts[1]) : "";
            if (values.putIfAbsent(key, value) != null || key.isEmpty()) throw ApiException.validation();
        }
        return values;
    }

    private static String decodeQueryPart(String value) {
        try {
            return URLDecoder.decode(value, StandardCharsets.UTF_8);
        } catch (IllegalArgumentException e) {
            throw ApiException.validation();
        }
    }

    private static void rejectUnknownFields(Map<String, ?> values, Set<String> allowed) {
        if (!allowed.containsAll(values.keySet())) throw ApiException.validation();
    }

    private static ApiException mapFailure(RuntimeException failure) {
        if (failure instanceof ApiException apiException) return apiException;
        if (failure instanceof ConcurrentJobUpdateException) return ApiException.conflict();
        if (failure instanceof IllegalArgumentException) return ApiException.validation();
        if (hasCause(failure, JedisException.class)) return ApiException.unavailable(failure);
        if (failure instanceof QueueException && failure.getMessage() != null
                && failure.getMessage().contains("changed concurrently")) return ApiException.conflict();
        if (failure instanceof RetryException && failure.getMessage() != null
                && failure.getMessage().contains("concurrently")) return ApiException.conflict();
        return ApiException.internal(failure);
    }

    private static boolean hasCause(Throwable failure, Class<? extends Throwable> type) {
        for (Throwable current = failure; current != null; current = current.getCause()) {
            if (type.isInstance(current)) return true;
        }
        return false;
    }

    private void sendError(HttpExchange exchange, ApiException exception) throws IOException {
        sendJson(exchange, exception.httpStatus(), ErrorResponse.from(exception));
    }

    private void sendJson(HttpExchange exchange, int status, Object response) throws IOException {
        byte[] body;
        try {
            body = codec.encode(response).getBytes(StandardCharsets.UTF_8);
        } catch (RuntimeException e) {
            LOGGER.log(Level.SEVERE, "Failed to encode management API response ({0})",
                    e.getClass().getSimpleName());
            status = 500;
            body = "{\"error\":{\"code\":\"INTERNAL_ERROR\",\"message\":\"An internal error occurred\"}}"
                    .getBytes(StandardCharsets.UTF_8);
        }
        exchange.getResponseHeaders().set("Content-Type", JSON_CONTENT_TYPE);
        exchange.sendResponseHeaders(status, body.length);
        exchange.getResponseBody().write(body);
    }

    private record JobView(
            String id,
            String type,
            String status,
            Map<String, Object> payload,
            Instant createdAt,
            Instant updatedAt,
            Map<String, String> metadata,
            int retryCount,
            int maxRetries,
            String lastErrorReason,
            Instant lastFailedAt,
            int priority,
            Instant scheduledAt,
            long revision
    ) {
        static JobView from(Job job) {
            return new JobView(job.id().toString(), job.type(), job.status().name(), job.payload().asMap(),
                    job.createdAt(), job.updatedAt(), job.metadata(), job.retryCount(), job.maxRetries(),
                    job.lastErrorReason().orElse(null), job.lastFailedAt().orElse(null), job.priority(),
                    job.scheduledAt().orElse(null), job.revision());
        }
    }

    private record QueueView(String name, long depth) { }
    private record QueueList(List<QueueView> queues) { }
    private record WorkerView(String id, String status, Instant startedAt) {
        static WorkerView from(WorkerInfo worker) {
            return new WorkerView(worker.workerId().toString(), worker.status().name(), worker.startedAt());
        }
    }
    private record WorkerList(List<WorkerView> workers) { }
    private record DeadJobPage(List<JobView> jobs, int offset, int limit) { }
}
