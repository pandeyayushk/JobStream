package io.github.pandeyayushk.jobstream.api;

import io.github.pandeyayushk.jobstream.config.ApiConfig;
import io.github.pandeyayushk.jobstream.config.ApiAuthenticationConfig;
import io.github.pandeyayushk.jobstream.job.Job;
import io.github.pandeyayushk.jobstream.job.JobId;
import io.github.pandeyayushk.jobstream.job.JobStatus;
import io.github.pandeyayushk.jobstream.metrics.ProcessLocalJobMetrics;
import io.github.pandeyayushk.jobstream.payload.Payload;
import io.github.pandeyayushk.jobstream.persistence.ConcurrentJobUpdateException;
import io.github.pandeyayushk.jobstream.persistence.JobRepository;
import io.github.pandeyayushk.jobstream.persistence.PersistenceException;
import io.github.pandeyayushk.jobstream.queue.JobQueue;
import io.github.pandeyayushk.jobstream.queue.JobSubmissionStore;
import io.github.pandeyayushk.jobstream.queue.QueueCoordinatorImp;
import io.github.pandeyayushk.jobstream.queue.QueueRegistry;
import io.github.pandeyayushk.jobstream.retry.DeadLetterQueue;
import io.github.pandeyayushk.jobstream.serialization.JacksonJsonCodec;
import io.github.pandeyayushk.jobstream.worker.WorkerId;
import io.github.pandeyayushk.jobstream.worker.WorkerInfo;
import io.github.pandeyayushk.jobstream.worker.WorkerRegistry;
import io.github.pandeyayushk.jobstream.worker.WorkerStatus;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ManagementApiIntegrationTest {
    private static final HttpClient HTTP = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(2)).build();

    @Test
    void submissionReturnsCommittedSnapshotAndCountsExactlyOnce() throws Exception {
        Fixture fixture = new Fixture(4096);
        try (JobStreamApiServer server = fixture.start()) {
            HttpResponse<String> response = fixture.send(server, "POST", "/api/v1/jobs",
                    "{\"type\":\"email\",\"payload\":{\"to\":\"user@example.test\"},\"queue\":\"mail\",\"priority\":12}");

            assertEquals(201, response.statusCode());
            assertJson(response);
            assertTrue(response.headers().firstValue("Location").orElseThrow().startsWith("/api/v1/jobs/"));
            assertTrue(response.body().contains("\"status\":\"QUEUED\""));
            assertTrue(response.body().contains("\"priority\":12"));
            assertTrue(response.body().contains("\"revision\":1"));
            assertEquals(1, fixture.metrics.snapshot().jobsSubmittedTotal());
            HttpResponse<String> metrics = fixture.send(server, "GET", "/metrics", null);
            assertEquals(200, metrics.statusCode());
            assertTrue(metrics.body().contains("\"jobs_submitted_total\":1"));

            String id = fixture.repository.all().getFirst().id().toString();
            HttpResponse<String> lookup = fixture.send(server, "GET", "/api/v1/jobs/" + id, null);
            assertEquals(200, lookup.statusCode());
            assertTrue(lookup.body().contains("\"payload\":{"));
            assertTrue(lookup.body().contains("user@example.test"));
        }
    }

    @Test
    void invalidSubmissionAndOversizedBodyDoNotIncrementCounter() throws Exception {
        Fixture fixture = new Fixture(128);
        try (JobStreamApiServer server = fixture.start()) {
            assertStatus(fixture.send(server, "POST", "/api/v1/jobs", "{bad"), 400, "VALIDATION_ERROR");
            assertStatus(fixture.send(server, "POST", "/api/v1/jobs", "{\"type\":\"email\"}"), 400, "VALIDATION_ERROR");
            assertStatus(fixture.send(server, "POST", "/api/v1/jobs",
                    "{\"type\":\"email\",\"payload\":{},\"queue\":\"q\",\"priority\":1.5}"),
                    400, "VALIDATION_ERROR");
            assertStatus(fixture.send(server, "POST", "/api/v1/jobs",
                    "{\"type\":\"email\",\"payload\":{},\"queue\":\"q\",\"status\":\"DEAD\"}"),
                    400, "VALIDATION_ERROR");
            assertStatus(fixture.send(server, "POST", "/api/v1/jobs", "{}", "text/plain"),
                    400, "VALIDATION_ERROR");
            assertStatus(fixture.send(server, "POST", "/api/v1/jobs", "x".repeat(256)),
                    413, "REQUEST_TOO_LARGE");
            assertEquals(0, fixture.metrics.snapshot().jobsSubmittedTotal());
        }
    }

    @Test
    void failedSubmissionDoesNotCountAndRedisFailuresAreSanitized() throws Exception {
        Fixture fixture = new Fixture(4096);
        fixture.submissionStore.fail.set(true);
        try (JobStreamApiServer server = fixture.start()) {
            HttpResponse<String> rejected = fixture.send(server, "POST", "/api/v1/jobs",
                    "{\"type\":\"email\",\"payload\":{},\"queue\":\"q\"}");
            assertStatus(rejected, 503, "SERVICE_UNAVAILABLE");
            assertFalse(rejected.body().contains("redis-password"));
            assertEquals(0, fixture.metrics.snapshot().jobsSubmittedTotal());
            assertEquals(200, fixture.send(server, "GET", "/health/live", null).statusCode());
        }
    }

    @Test
    void lookupDistinguishesMalformedAndMissingIds() throws Exception {
        Fixture fixture = new Fixture(4096);
        try (JobStreamApiServer server = fixture.start()) {
            assertStatus(fixture.send(server, "GET", "/api/v1/jobs/not-a-uuid", null),
                    400, "VALIDATION_ERROR");
            assertStatus(fixture.send(server, "GET", "/api/v1/jobs/" + JobId.generate(), null),
                    404, "NOT_FOUND");
        }
    }

    @Test
    void queuesAreLexicalWithPointInTimeDepthAndNoDlqEntry() throws Exception {
        Fixture fixture = new Fixture(4096);
        fixture.queueRegistry.names.addAll(List.of("zeta", "empty", "alpha"));
        fixture.queue.depths.put("alpha", 2L);
        fixture.queue.depths.put("zeta", 1L);
        try (JobStreamApiServer server = fixture.start()) {
            HttpResponse<String> response = fixture.send(server, "GET", "/api/v1/queues", null);
            assertEquals(200, response.statusCode());
            assertEquals("{\"queues\":[{\"name\":\"alpha\",\"depth\":2},"
                    + "{\"name\":\"empty\",\"depth\":0},{\"name\":\"zeta\",\"depth\":1}]}",
                    response.body());
            assertFalse(response.body().contains("dead-letter"));
        }
    }

    @Test
    void workersExposeOnlyActiveSupportedFieldsInDeterministicOrder() throws Exception {
        Fixture fixture = new Fixture(4096);
        WorkerInfo z = new WorkerInfo(WorkerId.fromString("00000000-0000-0000-0000-000000000002"), WorkerStatus.RUNNING,
                Instant.parse("2026-01-01T00:00:00Z"));
        WorkerInfo a = new WorkerInfo(WorkerId.fromString("00000000-0000-0000-0000-000000000001"), WorkerStatus.STOPPING,
                Instant.parse("2026-01-02T00:00:00Z"));
        WorkerInfo inactive = new WorkerInfo(WorkerId.fromString("00000000-0000-0000-0000-000000000003"),
                WorkerStatus.STOPPED, Instant.parse("2026-01-03T00:00:00Z"));
        fixture.workerRegistry.active.addAll(List.of(z, a));
        fixture.workerRegistry.inactive.add(inactive);
        try (JobStreamApiServer server = fixture.start()) {
            HttpResponse<String> response = fixture.send(server, "GET", "/api/v1/workers", null);
            assertEquals(200, response.statusCode());
            String firstId = a.workerId().toString().compareTo(z.workerId().toString()) < 0
                    ? a.workerId().toString() : z.workerId().toString();
            String secondId = firstId.equals(a.workerId().toString())
                    ? z.workerId().toString() : a.workerId().toString();
            assertTrue(response.body().indexOf(firstId) < response.body().indexOf(secondId));
            assertTrue(response.body().contains("\"startedAt\":"));
            assertFalse(response.body().contains("lastHeartbeat"));
            assertFalse(response.body().contains("processing"));
            assertFalse(response.body().contains(inactive.workerId().toString()));
        }
    }

    @Test
    void dlqListingUsesBoundedOffsetPaginationAndRequeueDoesNotCountMoveAgain() throws Exception {
        Fixture fixture = new Fixture(4096);
        Job deadOne = deadJob("dead-one");
        Job deadTwo = deadJob("dead-two");
        fixture.repository.save(deadOne);
        fixture.repository.save(deadTwo);
        fixture.deadLetterQueue.jobs.addAll(List.of(deadOne, deadTwo));
        try (JobStreamApiServer server = fixture.start()) {
            HttpResponse<String> page = fixture.send(server, "GET", "/api/v1/dlq?offset=1&limit=1", null);
            assertEquals(200, page.statusCode());
            assertTrue(page.body().contains("\"offset\":1"));
            assertTrue(page.body().contains("\"limit\":1"));
            assertTrue(page.body().contains(deadTwo.id().toString()));
            assertFalse(page.body().contains(deadOne.id().toString()));

            HttpResponse<String> requeued = fixture.send(server, "POST",
                    "/api/v1/dlq/" + deadOne.id() + "/requeue", "{\"queue\":\"manual\"}");
            assertEquals(200, requeued.statusCode());
            assertTrue(requeued.body().contains("\"status\":\"QUEUED\""));
            assertEquals(0, fixture.metrics.snapshot().jobsSubmittedTotal());
            assertEquals(0, fixture.metrics.snapshot().jobsMovedToDlqTotal());
        }
    }

    @Test
    void dlqMissingConflictAndInvalidRequestsMapCorrectly() throws Exception {
        Fixture fixture = new Fixture(4096);
        Job existing = Job.create("test", Payload.empty());
        fixture.repository.save(existing);
        try (JobStreamApiServer server = fixture.start()) {
            assertStatus(fixture.send(server, "GET", "/api/v1/dlq?limit=0", null), 400, "VALIDATION_ERROR");
            assertStatus(fixture.send(server, "GET", "/api/v1/dlq?offset=0&offset=1", null),
                    400, "VALIDATION_ERROR");
            assertStatus(fixture.send(server, "POST", "/api/v1/dlq/not-a-uuid/requeue", "{\"queue\":\"q\"}"),
                    400, "VALIDATION_ERROR");
            assertStatus(fixture.send(server, "POST", "/api/v1/dlq/" + JobId.generate() + "/requeue",
                    "{\"queue\":\"q\"}"), 404, "NOT_FOUND");
            assertStatus(fixture.send(server, "POST", "/api/v1/dlq/" + existing.id() + "/requeue",
                    "{\"queue\":\"q\"}"), 409, "CONFLICT");
            assertStatus(fixture.send(server, "POST", "/api/v1/dlq/" + JobId.generate() + "/requeue",
                    "{\"queue\":\" \"}"), 400, "VALIDATION_ERROR");
            assertEquals(0, fixture.metrics.snapshot().jobsMovedToDlqTotal());
        }
    }

    @Test
    void unknownRoutesWrongMethodsAndHealthContinueToWork() throws Exception {
        Fixture fixture = new Fixture(4096);
        try (JobStreamApiServer server = fixture.start()) {
            assertStatus(fixture.send(server, "GET", "/api/v1/nope", null), 404, "NOT_FOUND");
            assertStatus(fixture.send(server, "DELETE", "/api/v1/queues", null), 405, "METHOD_NOT_ALLOWED");
            assertEquals(200, fixture.send(server, "GET", "/health/live", null).statusCode());
            assertEquals(200, fixture.send(server, "GET", "/health/ready", null).statusCode());
        }
    }

    @Test
    void redisBackedQueueInspectionFailureReturnsSafeUnavailableError() throws Exception {
        Fixture fixture = new Fixture(4096);
        fixture.queueRegistry.failure = new io.github.pandeyayushk.jobstream.queue.QueueException(
                "redis-password=secret", new redis.clients.jedis.exceptions.JedisConnectionException("unavailable"));
        try (JobStreamApiServer server = fixture.start()) {
            HttpResponse<String> response = fixture.send(server, "GET", "/api/v1/queues", null);
            assertStatus(response, 503, "SERVICE_UNAVAILABLE");
            assertFalse(response.body().contains("redis-password"));
        }
    }

    @Test
    void metricsEndpointReturnsInjectedCountersAndCompleteSortedGaugeSnapshot() throws Exception {
        Fixture fixture = new Fixture(4096);
        fixture.metrics.recordJobSubmitted();
        fixture.metrics.recordJobSubmitted();
        fixture.metrics.recordJobCompleted();
        fixture.metrics.recordJobFailed();
        fixture.metrics.recordJobFailed();
        fixture.metrics.recordJobFailed();
        fixture.metrics.recordJobRetried();
        fixture.metrics.recordJobRetried();
        fixture.metrics.recordJobRetried();
        fixture.metrics.recordJobRetried();
        for (int i = 0; i < 5; i++) fixture.metrics.recordJobMovedToDlq();
        fixture.queueRegistry.names.addAll(List.of("zeta", "empty", "alpha"));
        fixture.queue.depths.put("alpha", 2L);
        fixture.queue.depths.put("zeta", 1L);
        fixture.workerRegistry.active.addAll(List.of(
                new WorkerInfo(WorkerId.fromString("00000000-0000-0000-0000-000000000001"),
                        WorkerStatus.RUNNING, Instant.EPOCH),
                new WorkerInfo(WorkerId.fromString("00000000-0000-0000-0000-000000000002"),
                        WorkerStatus.STOPPING, Instant.EPOCH)
        ));
        fixture.workerRegistry.inactive.add(new WorkerInfo(
                WorkerId.fromString("00000000-0000-0000-0000-000000000003"),
                WorkerStatus.STOPPED, Instant.EPOCH));

        try (JobStreamApiServer server = fixture.start()) {
            String expected = "{\"scope\":\"process\",\"counters\":{" +
                    "\"jobs_submitted_total\":2,\"jobs_completed_total\":1," +
                    "\"jobs_failed_total\":3,\"jobs_retried_total\":4," +
                    "\"jobs_moved_to_dlq_total\":5},\"gauges\":{" +
                    "\"queue_depth_total\":3,\"active_workers\":2,\"queues\":[" +
                    "{\"name\":\"alpha\",\"depth\":2},{\"name\":\"empty\",\"depth\":0}," +
                    "{\"name\":\"zeta\",\"depth\":1}]}}";
            HttpResponse<String> first = fixture.send(server, "GET", "/metrics", null);
            assertEquals(200, first.statusCode());
            assertJson(first);
            assertEquals(expected, first.body());
            assertFalse(first.body().contains("dead-letter"));
            assertFalse(first.body().contains("processing"));
            assertFalse(first.body().contains("lastHeartbeat"));

            HttpResponse<String> unchanged = fixture.send(server, "GET", "/metrics", null);
            assertEquals(expected, unchanged.body());
            fixture.metrics.recordJobSubmitted();
            HttpResponse<String> updated = fixture.send(server, "GET", "/metrics", null);
            assertTrue(updated.body().contains("\"jobs_submitted_total\":3"));
            assertEquals(3, fixture.workerRegistry.listCalls.get());
        }
    }

    @Test
    void incompleteMetricsGaugeSnapshotReturns503WithoutPartialMetricsAndKeepsServerAlive() throws Exception {
        Fixture fixture = new Fixture(4096);
        fixture.queueRegistry.names.addAll(List.of("alpha", "beta"));
        try (JobStreamApiServer server = fixture.start()) {
            fixture.queueRegistry.failure = new io.github.pandeyayushk.jobstream.queue.QueueException(
                    "redis-password=secret", new redis.clients.jedis.exceptions.JedisConnectionException("unavailable"));
            assertIncompleteMetrics(fixture.send(server, "GET", "/metrics", null));

            fixture.queueRegistry.failure = null;
            fixture.queue.failOnName = "beta";
            assertIncompleteMetrics(fixture.send(server, "GET", "/metrics", null));

            fixture.queue.failOnName = null;
            fixture.workerRegistry.fail.set(true);
            assertIncompleteMetrics(fixture.send(server, "GET", "/metrics", null));

            assertEquals(200, fixture.send(server, "GET", "/health/live", null).statusCode());
        }
    }

    @Test
    void unexpectedMetricsFailuresReturn500WithoutPartialMetricsAndKeepServerAlive() throws Exception {
        Fixture fixture = new Fixture(4096);
        fixture.queueRegistry.names.add("alpha");
        try (JobStreamApiServer server = fixture.start()) {
            fixture.queueRegistry.failure = new IllegalStateException("unexpected registry failure");
            assertIncompleteMetrics(fixture.send(server, "GET", "/metrics", null), 500, "INTERNAL_ERROR");

            fixture.queueRegistry.failure = null;
            fixture.queue.failure = new IllegalStateException("unexpected depth failure");
            assertIncompleteMetrics(fixture.send(server, "GET", "/metrics", null), 500, "INTERNAL_ERROR");

            fixture.queue.failure = null;
            fixture.workerRegistry.failure = new io.github.pandeyayushk.jobstream.worker.WorkerException(
                    "Invalid worker metadata", new IllegalArgumentException("malformed status"));
            assertIncompleteMetrics(fixture.send(server, "GET", "/metrics", null), 500, "INTERNAL_ERROR");

            assertEquals(200, fixture.send(server, "GET", "/health/live", null).statusCode());
        }
    }

    @Test
    void metricsSupportsOnlyGetAndUnknownRoutesRemainNotFound() throws Exception {
        Fixture fixture = new Fixture(4096);
        try (JobStreamApiServer server = fixture.start()) {
            assertStatus(fixture.send(server, "POST", "/metrics", "{}"), 405, "METHOD_NOT_ALLOWED");
            assertStatus(fixture.send(server, "GET", "/metrics-extra", null), 404, "NOT_FOUND");
        }
    }

    @Test
    void unexpectedInternalFailureUsesSanitizedErrorEnvelope() throws Exception {
        Fixture fixture = new Fixture(4096);
        fixture.repository.lookupFailure = new IllegalStateException("private-diagnostic stack details");
        try (JobStreamApiServer server = fixture.start()) {
            HttpResponse<String> response = fixture.send(server, "GET",
                    "/api/v1/jobs/00000000-0000-0000-0000-000000000001", null);
            assertStatus(response, 500, "INTERNAL_ERROR");
            assertFalse(response.body().contains("private-diagnostic"));
            assertFalse(response.body().contains("stack"));
        }
    }

    @Test
    void infrastructureFailuresWithoutRedisCauseReturn500AndConflictsRemain409() throws Exception {
        Fixture fixture = new Fixture(4096);
        fixture.queueRegistry.failure = new io.github.pandeyayushk.jobstream.queue.QueueException(
                "private queue diagnostic");
        fixture.repository.lookupFailure = new PersistenceException("private persistence diagnostic");
        try (JobStreamApiServer server = fixture.start()) {
            HttpResponse<String> queueFailure = fixture.send(server, "GET", "/metrics", null);
            assertIncompleteMetrics(queueFailure, 500, "INTERNAL_ERROR");
            assertFalse(queueFailure.body().contains("private queue diagnostic"));

            HttpResponse<String> persistenceFailure = fixture.send(server, "GET",
                    "/api/v1/jobs/00000000-0000-0000-0000-000000000001", null);
            assertStatus(persistenceFailure, 500, "INTERNAL_ERROR");
            assertFalse(persistenceFailure.body().contains("private persistence diagnostic"));

            fixture.repository.lookupFailure = new ConcurrentJobUpdateException("stale snapshot");
            assertStatus(fixture.send(server, "GET",
                    "/api/v1/jobs/00000000-0000-0000-0000-000000000001", null), 409, "CONFLICT");

            assertEquals(200, fixture.send(server, "GET", "/health/live", null).statusCode());
        }
    }

    @Test
    void authenticationProtectsEveryManagementRouteButNotLivenessOrUnknownRoutes() throws Exception {
        String token = "highEntropyApiToken_0123456789abcdef";
        Fixture fixture = new Fixture(4096);
        Job dead = deadJob("protected-dead-job");
        fixture.repository.save(dead);
        fixture.deadLetterQueue.jobs.add(dead);
        try (JobStreamApiServer server = fixture.start(ApiAuthenticationConfig.bearerToken(token))) {
            List<String[]> protectedRoutes = List.of(
                    new String[]{"GET", "/metrics", ""},
                    new String[]{"POST", "/api/v1/jobs", "{bad"},
                    new String[]{"GET", "/api/v1/jobs/" + dead.id(), ""},
                    new String[]{"GET", "/api/v1/queues", ""},
                    new String[]{"GET", "/api/v1/workers", ""},
                    new String[]{"GET", "/api/v1/dlq", ""},
                    new String[]{"POST", "/api/v1/dlq/" + dead.id() + "/requeue", "{\"queue\":\"next\"}"}
            );
            for (String[] route : protectedRoutes) {
                for (String authorization : new String[]{null, "Bearer wrong"}) {
                    HttpResponse<String> response = fixture.send(server, route[0], route[1], route[2],
                            "application/json", authorization);
                    assertStatus(response, 401, "UNAUTHORIZED");
                    assertEquals("Bearer", response.headers().firstValue("WWW-Authenticate").orElseThrow());
                    assertFalse(response.body().contains(token));
                }
            }
            for (String malformed : new String[]{"", "Basic " + token, "Bearer", "Bearer ", "Bearer a b"}) {
                assertStatus(fixture.send(server, "GET", "/metrics", null,
                        "application/json", malformed), 401, "UNAUTHORIZED");
            }
            assertStatus(fixture.send(server, "GET", "/metrics?token=" + token, null), 401, "UNAUTHORIZED");
            assertStatus(fixture.sendWithCookie(server, "/metrics", token), 401, "UNAUTHORIZED");
            assertStatus(fixture.send(server, "GET", "/api/v1/nope", null), 404, "NOT_FOUND");
            assertStatus(fixture.send(server, "GET", "/unknown", null), 404, "NOT_FOUND");
            assertEquals(200, fixture.send(server, "GET", "/health/live", null).statusCode());
            assertStatus(fixture.send(server, "GET", "/health/ready", null), 401, "UNAUTHORIZED");
            assertEquals(0, fixture.readinessCalls.get());
            assertEquals(0, fixture.metrics.snapshot().jobsSubmittedTotal());
            assertEquals(1, fixture.repository.all().size());
            assertEquals(1, fixture.deadLetterQueue.jobs.size());
            assertEquals(0, fixture.repository.lookupCalls.get());
            assertEquals(0, fixture.queueRegistry.listCalls.get());
            assertEquals(0, fixture.queue.sizeCalls.get());
            assertEquals(0, fixture.workerRegistry.listCalls.get());
            assertEquals(0, fixture.deadLetterQueue.listCalls.get());
            assertEquals(0, fixture.deadLetterQueue.requeueCalls.get());

            assertEquals(200, fixture.send(server, "GET", "/metrics", null,
                    "application/json", "Bearer " + token).statusCode());
            HttpResponse<String> submission = fixture.send(server, "POST", "/api/v1/jobs",
                    "{\"type\":\"authorized\",\"payload\":{},\"queue\":\"secure\"}",
                    "application/json", "Bearer " + token);
            assertEquals(201, submission.statusCode());
            String createdId = fixture.repository.all().stream()
                    .filter(job -> job.type().equals("authorized")).findFirst().orElseThrow().id().toString();
            assertEquals(200, fixture.send(server, "GET", "/api/v1/jobs/" + createdId, null,
                    "application/json", "Bearer " + token).statusCode());
            assertEquals(200, fixture.send(server, "GET", "/api/v1/queues", null,
                    "application/json", "Bearer " + token).statusCode());
            assertEquals(200, fixture.send(server, "GET", "/api/v1/workers", null,
                    "application/json", "Bearer " + token).statusCode());
            assertEquals(200, fixture.send(server, "GET", "/api/v1/dlq", null,
                    "application/json", "Bearer " + token).statusCode());
            assertEquals(200, fixture.send(server, "POST", "/api/v1/dlq/" + dead.id() + "/requeue",
                    "{\"queue\":\"next\"}", "application/json", "Bearer " + token).statusCode());
            assertEquals(200, fixture.send(server, "GET", "/health/ready", null,
                    "application/json", "Bearer " + token).statusCode());
            assertEquals(1, fixture.readinessCalls.get());
            assertEquals(1, fixture.metrics.snapshot().jobsSubmittedTotal());
            assertStatus(fixture.send(server, "DELETE", "/api/v1/queues", null,
                    "application/json", "Bearer " + token), 405, "METHOD_NOT_ALLOWED");
            assertEquals(200, fixture.send(server, "GET", "/health/live", null).statusCode());
        }
    }

    @Test
    void duplicateAuthorizationHeadersAreRejectedWithoutRedisOrMutation() throws Exception {
        Fixture fixture = new Fixture(4096);
        try (JobStreamApiServer server = fixture.start(
                ApiAuthenticationConfig.bearerToken("duplicateHeaderTestToken_0123456789"))) {
            HttpResponse<String> response = fixture.sendDuplicateAuthorization(server,
                    "POST", "/api/v1/jobs", "{\"type\":\"test\",\"payload\":{},\"queue\":\"q\"}",
                    "Bearer duplicateHeaderTestToken_0123456789", "Bearer other");
            assertStatus(response, 401, "UNAUTHORIZED");
            assertEquals(0, fixture.metrics.snapshot().jobsSubmittedTotal());
            assertTrue(fixture.repository.all().isEmpty());
        }
    }

    private static Job deadJob(String type) {
        return Job.create(type, Payload.empty())
                .withStatus(JobStatus.QUEUED)
                .withStatus(JobStatus.PROCESSING)
                .withStatus(JobStatus.FAILED)
                .withStatus(JobStatus.DEAD);
    }

    private static void assertStatus(HttpResponse<String> response, int status, String code) {
        assertEquals(status, response.statusCode());
        assertTrue(response.headers().firstValue("Content-Type").orElse("").startsWith("application/json"));
        assertTrue(response.body().contains("\"code\":\"" + code + "\""));
    }

    private static void assertJson(HttpResponse<String> response) {
        assertTrue(response.headers().firstValue("Content-Type").orElse("").startsWith("application/json"));
    }

    private static void assertIncompleteMetrics(HttpResponse<String> response) {
        assertIncompleteMetrics(response, 503, "SERVICE_UNAVAILABLE");
    }

    private static void assertIncompleteMetrics(HttpResponse<String> response, int status, String code) {
        assertStatus(response, status, code);
        assertFalse(response.body().contains("counters"));
        assertFalse(response.body().contains("gauges"));
        assertFalse(response.body().contains("redis-password"));
    }

    private static final class Fixture {
        private final ProcessLocalJobMetrics metrics = new ProcessLocalJobMetrics();
        private final InMemoryRepository repository = new InMemoryRepository();
        private final FakeSubmissionStore submissionStore = new FakeSubmissionStore(repository);
        private final FakeQueueRegistry queueRegistry = new FakeQueueRegistry();
        private final FakeQueue queue = new FakeQueue();
        private final FakeWorkerRegistry workerRegistry = new FakeWorkerRegistry();
        private final FakeDeadLetterQueue deadLetterQueue = new FakeDeadLetterQueue();
        private final java.util.concurrent.atomic.AtomicInteger readinessCalls = new java.util.concurrent.atomic.AtomicInteger();
        private final int maxBody;

        private Fixture(int maxBody) { this.maxBody = maxBody; }

        JobStreamApiServer start() {
            return start(ApiAuthenticationConfig.disabled());
        }

        JobStreamApiServer start(ApiAuthenticationConfig authenticationConfig) {
            JobStreamApiServer server = new JobStreamApiServer(
                    new ApiConfig("127.0.0.1", 0, maxBody, 2, 16),
                    readinessCalls::incrementAndGet,
                    JacksonJsonCodec.shared(),
                    new ApiManagementDependencies(
                            new QueueCoordinatorImp(submissionStore, metrics), repository,
                            queueRegistry, queue, workerRegistry, deadLetterQueue, metrics
                    ), authenticationConfig
            );
            server.start();
            return server;
        }

        HttpResponse<String> send(JobStreamApiServer server, String method, String path, String body)
                throws IOException, InterruptedException {
            return send(server, method, path, body, "application/json");
        }

        HttpResponse<String> send(JobStreamApiServer server, String method, String path, String body, String contentType)
                throws IOException, InterruptedException {
            return send(server, method, path, body, contentType, null);
        }

        HttpResponse<String> send(JobStreamApiServer server, String method, String path, String body,
                                  String contentType, String authorization)
                throws IOException, InterruptedException {
            HttpRequest.Builder builder = HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + server.boundPort() + path))
                    .timeout(Duration.ofSeconds(4));
            if (authorization != null) builder.header("Authorization", authorization);
            if (body == null) builder.method(method, HttpRequest.BodyPublishers.noBody());
            else builder.header("Content-Type", contentType)
                    .method(method, HttpRequest.BodyPublishers.ofString(body));
            return HTTP.send(builder.build(), HttpResponse.BodyHandlers.ofString());
        }

        HttpResponse<String> sendWithCookie(JobStreamApiServer server, String path, String token)
                throws IOException, InterruptedException {
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + server.boundPort() + path))
                    .header("Cookie", "token=" + token)
                    .timeout(Duration.ofSeconds(4)).GET().build();
            return HTTP.send(request, HttpResponse.BodyHandlers.ofString());
        }

        HttpResponse<String> sendDuplicateAuthorization(JobStreamApiServer server, String method, String path,
                                                        String body, String first, String second)
                throws IOException, InterruptedException {
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create("http://127.0.0.1:" + server.boundPort() + path))
                    .header("Authorization", first).header("Authorization", second)
                    .header("Content-Type", "application/json")
                    .timeout(Duration.ofSeconds(4))
                    .method(method, HttpRequest.BodyPublishers.ofString(body)).build();
            return HTTP.send(request, HttpResponse.BodyHandlers.ofString());
        }
    }

    private static final class InMemoryRepository implements JobRepository {
        private final Map<JobId, Job> jobs = new ConcurrentHashMap<>();
        private final java.util.concurrent.atomic.AtomicInteger lookupCalls = new java.util.concurrent.atomic.AtomicInteger();
        private volatile RuntimeException lookupFailure;

        @Override public Job save(Job job) {
            Job current = jobs.get(job.id());
            if ((current == null && job.revision() != 0)
                    || (current != null && current.revision() != job.revision())) {
                throw new ConcurrentJobUpdateException("stale");
            }
            Job persisted = job.withRevision(job.revision() + 1);
            jobs.put(job.id(), persisted);
            return persisted;
        }
        @Override public Optional<Job> findById(JobId id) {
            lookupCalls.incrementAndGet();
            if (lookupFailure != null) throw lookupFailure;
            return Optional.ofNullable(jobs.get(id));
        }
        @Override public boolean delete(JobId id) { return jobs.remove(id) != null; }
        @Override public List<Job> findByStatus(JobStatus status) {
            return jobs.values().stream().filter(job -> job.status() == status).toList();
        }
        @Override public boolean exists(JobId id) { return jobs.containsKey(id); }
        List<Job> all() { return new ArrayList<>(jobs.values()); }
    }

    private static final class FakeSubmissionStore implements JobSubmissionStore {
        private final InMemoryRepository repository;
        private final AtomicBoolean fail = new AtomicBoolean();
        private FakeSubmissionStore(InMemoryRepository repository) { this.repository = repository; }
        @Override public Job submit(Job original, Job queued, String queueName) {
            if (fail.get()) throw new io.github.pandeyayushk.jobstream.queue.QueueException(
                    "connection failure: redis-password=secret",
                    new redis.clients.jedis.exceptions.JedisConnectionException("unavailable"));
            return repository.save(queued);
        }
    }

    private static final class FakeQueueRegistry implements QueueRegistry {
        private final List<String> names = new CopyOnWriteArrayList<>();
        private final java.util.concurrent.atomic.AtomicInteger listCalls = new java.util.concurrent.atomic.AtomicInteger();
        private volatile RuntimeException failure;
        @Override public void registerQueue(String queueName) { names.add(queueName); }
        @Override public List<String> listQueues() {
            listCalls.incrementAndGet();
            if (failure != null) throw failure;
            return names.stream().sorted().toList();
        }
    }

    private static final class FakeQueue implements JobQueue {
        private final Map<String, Long> depths = new ConcurrentHashMap<>();
        private final java.util.concurrent.atomic.AtomicInteger sizeCalls = new java.util.concurrent.atomic.AtomicInteger();
        private volatile String failOnName;
        private volatile RuntimeException failure;
        @Override public void enqueue(JobId id, String queueName) { depths.merge(queueName, 1L, Long::sum); }
        @Override public Optional<JobId> dequeue(String queueName, Duration timeout) { return Optional.empty(); }
        @Override public Optional<JobId> dequeueNonBlocking(String queueName) { return Optional.empty(); }
        @Override public long size(String queueName) {
            sizeCalls.incrementAndGet();
            if (failure != null) throw failure;
            if (queueName.equals(failOnName)) {
                throw new io.github.pandeyayushk.jobstream.queue.QueueException(
                        "redis-password=secret",
                        new redis.clients.jedis.exceptions.JedisConnectionException("unavailable"));
            }
            return depths.getOrDefault(queueName, 0L);
        }
        @Override public List<JobId> peek(String queueName, int count) { return List.of(); }
    }

    private static final class FakeWorkerRegistry implements WorkerRegistry {
        private final List<WorkerInfo> active = new CopyOnWriteArrayList<>();
        private final List<WorkerInfo> inactive = new CopyOnWriteArrayList<>();
        private final AtomicBoolean fail = new AtomicBoolean();
        private volatile RuntimeException failure;
        private final java.util.concurrent.atomic.AtomicInteger listCalls = new java.util.concurrent.atomic.AtomicInteger();
        @Override public void register(WorkerInfo info) { active.add(info); }
        @Override public void heartbeat(WorkerId id) { }
        @Override public void deregister(WorkerId id) { active.removeIf(info -> info.workerId().equals(id)); }
        @Override public List<WorkerInfo> listActiveWorkers() {
            listCalls.incrementAndGet();
            if (failure != null) throw failure;
            if (fail.get()) throw new io.github.pandeyayushk.jobstream.worker.WorkerException(
                    "redis-password=secret",
                    new redis.clients.jedis.exceptions.JedisConnectionException("unavailable"));
            return List.copyOf(active);
        }
        @Override public Optional<WorkerInfo> getWorker(WorkerId id) {
            return active.stream().filter(info -> info.workerId().equals(id)).findFirst();
        }
    }

    private static final class FakeDeadLetterQueue implements DeadLetterQueue {
        private final List<Job> jobs = new CopyOnWriteArrayList<>();
        private final java.util.concurrent.atomic.AtomicInteger listCalls = new java.util.concurrent.atomic.AtomicInteger();
        private final java.util.concurrent.atomic.AtomicInteger requeueCalls = new java.util.concurrent.atomic.AtomicInteger();
        @Override public void moveToDeadLetter(Job job, String reason) { jobs.add(job); }
        @Override public List<Job> listDeadJobs(int offset, int limit) {
            listCalls.incrementAndGet();
            if (offset >= jobs.size()) return List.of();
            return List.copyOf(jobs.subList(offset, Math.min(jobs.size(), offset + limit)));
        }
        @Override public Optional<Job> requeue(JobId id, String queueName) {
            requeueCalls.incrementAndGet();
            for (Job job : jobs) {
                if (job.id().equals(id)) {
                    jobs.remove(job);
                    return Optional.of(job.resetRetryForRequeue());
                }
            }
            return Optional.empty();
        }
        @Override public void purge() { jobs.clear(); }
        @Override public long size() { return jobs.size(); }
    }
}
