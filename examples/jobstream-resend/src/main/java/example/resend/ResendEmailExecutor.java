package example.resend;

import io.github.pandeyayushk.jobstream.executor.ExecutionResult;
import io.github.pandeyayushk.jobstream.executor.JobExecutor;
import io.github.pandeyayushk.jobstream.job.Job;
import io.github.pandeyayushk.jobstream.payload.Payload;
import io.github.pandeyayushk.jobstream.serialization.JacksonJsonCodec;
import tools.jackson.core.JacksonException;

import java.io.IOException;
import java.net.ConnectException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;

/** Sends one email using Resend's REST API. Network and provider failures are retryable Job failures. */
public final class ResendEmailExecutor implements JobExecutor {
    static final URI RESEND_EMAILS_ENDPOINT = URI.create("https://api.resend.com/emails");
    private static final Logger LOGGER = Logger.getLogger(ResendEmailExecutor.class.getName());
    private static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(10);

    private final Supplier<ResendConfiguration> configuration;
    private final HttpClient httpClient;
    private final URI endpoint;

    public ResendEmailExecutor() {
        this(ResendConfiguration::load,
                HttpClient.newBuilder().connectTimeout(CONNECT_TIMEOUT).build(),
                RESEND_EMAILS_ENDPOINT);
    }

    ResendEmailExecutor(Supplier<ResendConfiguration> configuration, HttpClient httpClient, URI endpoint) {
        this.configuration = configuration;
        this.httpClient = httpClient;
        this.endpoint = endpoint;
    }

    @Override
    public ExecutionResult execute(Job job) {
        if (job == null) return ExecutionResult.failure("Email Job is missing.");

        EmailPayload email;
        try {
            email = EmailPayload.from(job.payload());
        } catch (InvalidEmailPayload invalid) {
            return ExecutionResult.failure(invalid.getMessage());
        }

        ResendConfiguration config;
        try {
            config = configuration.get();
        } catch (ResendConfigurationException invalidConfiguration) {
            return ExecutionResult.failure(invalidConfiguration.getMessage());
        }

        Map<String, Object> requestJson = new LinkedHashMap<>();
        requestJson.put("from", config.from());
        requestJson.put("to", List.of(email.to()));
        requestJson.put("subject", email.subject());
        email.text().ifPresent(value -> requestJson.put("text", value));
        email.html().ifPresent(value -> requestJson.put("html", value));

        String body;
        try {
            body = JacksonJsonCodec.shared().encode(requestJson);
        } catch (JacksonException serializationFailure) {
            return ExecutionResult.failure("Could not serialize the Resend email request.");
        }

        HttpRequest request = HttpRequest.newBuilder(endpoint)
                .timeout(config.timeout())
                .header("Authorization", "Bearer " + config.apiKey())
                .header("Content-Type", "application/json")
                .header("Idempotency-Key", job.id().toString())
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();

        HttpResponse<String> response;
        try {
            response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
        } catch (HttpTimeoutException timeout) {
            return ExecutionResult.failure("Resend request timed out.");
        } catch (ConnectException connectionFailure) {
            return ExecutionResult.failure("Could not connect to the Resend API.");
        } catch (IOException networkFailure) {
            return ExecutionResult.failure("Resend request failed due to a network error.");
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return ExecutionResult.failure("Resend request was interrupted.");
        }

        int status = response.statusCode();
        if (status < 200 || status >= 300) {
            return ExecutionResult.failure("Resend rejected the email request (HTTP " + status + ").");
        }

        Optional<String> messageId = extractMessageId(response.body());
        if (messageId.isPresent()) {
            LOGGER.log(Level.INFO, "Resend accepted Job {0}; message ID {1}",
                    new Object[]{job.id(), messageId.get()});
        } else {
            LOGGER.log(Level.INFO, "Resend accepted Job {0}; response did not include a message ID", job.id());
        }
        return ExecutionResult.success();
    }

    static Optional<String> extractMessageId(String responseBody) {
        if (responseBody == null || responseBody.isBlank()) return Optional.empty();
        try {
            Object id = JacksonJsonCodec.shared().decodeObject(responseBody).get("id");
            return id instanceof String value && !value.isBlank() ? Optional.of(value) : Optional.empty();
        } catch (RuntimeException malformedResponse) {
            return Optional.empty();
        }
    }

    private record EmailPayload(String to, String subject, Optional<String> text, Optional<String> html) {
        static EmailPayload from(Payload payload) {
            if (payload == null) throw new InvalidEmailPayload("Email payload is missing.");
            String to = requiredString(payload, "to", "Recipient email is required.");
            if (!isValidRecipient(to)) {
                throw new InvalidEmailPayload("Recipient email must be a single valid email address.");
            }
            String subject = requiredString(payload, "subject", "Email subject is required.");
            Optional<String> text = optionalString(payload, "text");
            Optional<String> html = optionalString(payload, "html");
            if (payload.containsKey("text") && text.isEmpty()) {
                throw new InvalidEmailPayload("Email field 'text' must be a string.");
            }
            if (payload.containsKey("html") && html.isEmpty()) {
                throw new InvalidEmailPayload("Email field 'html' must be a string.");
            }
            text = text.filter(value -> !value.isBlank());
            html = html.filter(value -> !value.isBlank());
            if (text.isEmpty() && html.isEmpty()) {
                throw new InvalidEmailPayload("Provide at least one non-empty email body field: 'text' or 'html'.");
            }
            return new EmailPayload(to, subject, text, html);
        }

        private static String requiredString(Payload payload, String field, String message) {
            return payload.getString(field).filter(value -> !value.isBlank())
                    .orElseThrow(() -> new InvalidEmailPayload(message));
        }

        private static Optional<String> optionalString(Payload payload, String field) {
            return payload.getString(field);
        }

        private static boolean isValidRecipient(String value) {
            return value.length() <= 254 && value.matches("[^\\s@<>]+@[^\\s@<>]+\\.[^\\s@<>]+");
        }
    }

    private static final class InvalidEmailPayload extends RuntimeException {
        private InvalidEmailPayload(String safeMessage) { super(safeMessage); }
    }
}
