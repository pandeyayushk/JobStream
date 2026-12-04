package example.resend;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.github.pandeyayushk.jobstream.executor.ExecutionResult;
import io.github.pandeyayushk.jobstream.job.Job;
import io.github.pandeyayushk.jobstream.payload.Payload;
import io.github.pandeyayushk.jobstream.serialization.JacksonJsonCodec;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Locale;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class ResendEmailExecutorTest {
    private static final String TEST_API_KEY = "test-secret-that-must-not-be-logged";
    private HttpServer server;
    private ExecutorService serverExecutor;
    private final AtomicReference<Integer> responseStatus = new AtomicReference<>(200);
    private final AtomicReference<String> responseBody = new AtomicReference<>("{\"id\":\"resend-message-123\"}");
    private final AtomicReference<Map<String, String>> requestHeaders = new AtomicReference<>(Map.of());
    private final AtomicReference<String> requestBody = new AtomicReference<>("");
    private volatile CountDownLatch requestEntered;
    private volatile CountDownLatch releaseRequest;
    private ResendEmailExecutor executor;
    private URI endpoint;

    @BeforeEach
    void startServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0), 0);
        serverExecutor = Executors.newSingleThreadExecutor(runnable -> {
            Thread thread = new Thread(runnable, "resend-test-server");
            thread.setDaemon(true);
            return thread;
        });
        server.setExecutor(serverExecutor);
        server.createContext("/emails", this::handleRequest);
        server.start();
        endpoint = URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/emails");
        executor = executorFor(endpoint, Duration.ofSeconds(2));
    }

    @AfterEach
    void stopServer() {
        if (releaseRequest != null) releaseRequest.countDown();
        if (server != null) server.stop(0);
        if (serverExecutor != null) serverExecutor.shutdownNow();
    }

    @Test
    void successfulTextRequestUsesConfiguredSenderAndStableJobIdempotencyKey() {
        Job job = job(Map.of("to", "person@example.test", "subject", "Hello", "text", "Plain body"));

        ExecutionResult result = executor.execute(job);

        assertTrue(result.isSuccess());
        assertEquals("Bearer " + TEST_API_KEY, requestHeaders.get().get("authorization"));
        assertTrue(requestHeaders.get().get("content-type").startsWith("application/json"));
        assertEquals(job.id().toString(), requestHeaders.get().get("idempotency-key"));
        Map<String, Object> json = JacksonJsonCodec.shared().decodeObject(requestBody.get());
        assertEquals("onboarding@resend.dev", json.get("from"));
        assertEquals(java.util.List.of("person@example.test"), json.get("to"));
        assertEquals("Hello", json.get("subject"));
        assertEquals("Plain body", json.get("text"));
        assertFalse(json.containsKey("html"));
        assertFalse(requestBody.get().contains(TEST_API_KEY));
    }

    @Test
    void successfulHtmlRequestAndMessageIdAreHandled() {
        ExecutionResult result = executor.execute(job(Map.of(
                "to", "person@example.test", "subject", "HTML", "html", "<p>Hello</p>")));

        assertTrue(result.isSuccess());
        assertEquals("<p>Hello</p>", JacksonJsonCodec.shared().decodeObject(requestBody.get()).get("html"));
        assertEquals("resend-message-123", ResendEmailExecutor.extractMessageId(responseBody.get()).orElseThrow());
    }

    @Test
    void providerErrorStatusesBecomeSanitizedJobFailures() {
        for (int status : new int[]{401, 422, 500}) {
            responseStatus.set(status);
            responseBody.set("{\"message\":\"private provider response\"}");
            ExecutionResult result = executor.execute(job(validPayload()));
            assertFalse(result.isSuccess());
            assertEquals("Resend rejected the email request (HTTP " + status + ").",
                    result.getErrorMessage().orElseThrow());
            assertFalse(result.getErrorMessage().orElseThrow().contains("private provider response"));
        }
    }

    @Test
    void connectionFailureIsReportedWithoutRawExceptionDetails() throws Exception {
        int port;
        try (ServerSocket reservation = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            port = reservation.getLocalPort();
        }
        ResendEmailExecutor noServer = executorFor(URI.create("http://127.0.0.1:" + port + "/emails"),
                Duration.ofMillis(500));

        ExecutionResult result = noServer.execute(job(validPayload()));

        assertFalse(result.isSuccess());
        assertTrue(result.getErrorMessage().orElseThrow().contains("connect"));
        assertFalse(result.getErrorMessage().orElseThrow().contains("127.0.0.1"));
    }

    @Test
    void requestTimeoutIsConvertedToFailureAndServerCanBeReleased() throws Exception {
        requestEntered = new CountDownLatch(1);
        releaseRequest = new CountDownLatch(1);
        ResendEmailExecutor shortTimeout = executorFor(endpoint, Duration.ofMillis(150));

        ExecutionResult result = shortTimeout.execute(job(validPayload()));

        assertTrue(requestEntered.await(1, TimeUnit.SECONDS));
        assertFalse(result.isSuccess());
        assertEquals("Resend request timed out.", result.getErrorMessage().orElseThrow());
    }

    @Test
    void missingConfigurationFailsWithUsefulSafeMessages() {
        ResendEmailExecutor noKey = new ResendEmailExecutor(() -> {
            throw new ResendConfigurationException("RESEND_API_KEY is missing.");
        }, HttpClient.newHttpClient(), endpoint);
        ExecutionResult result = noKey.execute(job(validPayload()));
        assertEquals("RESEND_API_KEY is missing.", result.getErrorMessage().orElseThrow());
        assertFalse(result.getErrorMessage().orElseThrow().contains(TEST_API_KEY));
    }

    @Test
    void invalidRecipientAndMissingSubjectAreRejectedBeforeHttpRequest() {
        ExecutionResult invalidRecipient = executor.execute(job(Map.of(
                "to", "not an email", "subject", "Hi", "text", "body")));
        assertEquals("Recipient email must be a single valid email address.",
                invalidRecipient.getErrorMessage().orElseThrow());

        ExecutionResult missingSubject = executor.execute(job(Map.of(
                "to", "person@example.test", "text", "body")));
        assertEquals("Email subject is required.", missingSubject.getErrorMessage().orElseThrow());
        assertEquals("", requestBody.get());
    }

    @Test
    void bothTextAndHtmlMayBeOmittedIndividuallyButNotTogether() {
        ExecutionResult missingContent = executor.execute(job(Map.of(
                "to", "person@example.test", "subject", "No body")));
        assertFalse(missingContent.isSuccess());
        assertTrue(missingContent.getErrorMessage().orElseThrow().contains("text"));

        ExecutionResult both = executor.execute(job(Map.of(
                "to", "person@example.test", "subject", "Both", "text", "plain", "html", "<b>html</b>")));
        assertTrue(both.isSuccess());
        Map<String, Object> json = JacksonJsonCodec.shared().decodeObject(requestBody.get());
        assertEquals("plain", json.get("text"));
        assertEquals("<b>html</b>", json.get("html"));
    }

    @Test
    void noMessageIdInSuccessfulResponseIsStillSuccess() {
        responseBody.set("{}");
        assertTrue(executor.execute(job(validPayload())).isSuccess());
        assertTrue(ResendEmailExecutor.extractMessageId("not-json").isEmpty());
    }

    private void handleRequest(HttpExchange exchange) throws IOException {
        Map<String, String> headers = new HashMap<>();
        exchange.getRequestHeaders().forEach((name, values) -> headers.put(name.toLowerCase(Locale.ROOT), values.getFirst()));
        requestHeaders.set(Map.copyOf(headers));
        requestBody.set(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
        CountDownLatch entered = requestEntered;
        CountDownLatch release = releaseRequest;
        if (entered != null) entered.countDown();
        if (release != null) {
            try {
                release.await(2, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }
        byte[] response = responseBody.get().getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(responseStatus.get(), response.length);
        try (var output = exchange.getResponseBody()) {
            output.write(response);
        }
    }

    private ResendEmailExecutor executorFor(URI uri, Duration timeout) {
        ResendConfiguration config = new ResendConfiguration(TEST_API_KEY, "onboarding@resend.dev", timeout);
        return new ResendEmailExecutor(() -> config,
                HttpClient.newBuilder().connectTimeout(Duration.ofMillis(300)).build(), uri);
    }

    private static Job job(Map<String, Object> payload) {
        return Job.create("email.send", Payload.of(payload));
    }

    private static Map<String, Object> validPayload() {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("to", "person@example.test");
        payload.put("subject", "Test");
        payload.put("text", "Hello");
        return payload;
    }

}
