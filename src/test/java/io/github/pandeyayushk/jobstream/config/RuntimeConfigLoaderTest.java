package io.github.pandeyayushk.jobstream.config;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class RuntimeConfigLoaderTest {
    @TempDir
    Path tempDir;

    @Test
    void loadsDocumentedDefaultsWithoutReadingProcessEnvironment() {
        RuntimeConfig config = RuntimeConfigLoader.load(Map.of(), Map.of());

        assertEquals("localhost", config.redis().host());
        assertEquals(6379, config.redis().port());
        assertNull(config.redis().password());
        assertEquals(Duration.ofSeconds(2), config.redis().connectTimeout());
        assertEquals(Duration.ofSeconds(2), config.redis().commandTimeout());
        assertEquals("127.0.0.1", config.api().bindAddress());
        assertEquals(8080, config.api().port());
        assertEquals(new WorkerRuntimeConfig("default", 4, Duration.ofSeconds(30)), config.worker());
        assertEquals(new SchedulerRuntimeConfig(Duration.ofMillis(250), 100), config.scheduler());
    }

    @Test
    void cliOverridesEnvironmentAndEnvironmentOverridesDefaults() {
        RuntimeConfig config = RuntimeConfigLoader.load(
                Map.of(RuntimeConfigLoader.REDIS_HOST, "cli-redis",
                        RuntimeConfigLoader.WORKER_CONCURRENCY, "8"),
                Map.of(RuntimeConfigLoader.REDIS_HOST, "env-redis",
                        RuntimeConfigLoader.REDIS_PORT, "6381",
                        RuntimeConfigLoader.API_PORT, "8081",
                        RuntimeConfigLoader.WORKER_CONCURRENCY, "6",
                        RuntimeConfigLoader.SCHEDULER_BATCH_SIZE, "250")
        );

        assertEquals("cli-redis", config.redis().host());
        assertEquals(6381, config.redis().port());
        assertEquals(8081, config.api().port());
        assertEquals(8, config.worker().concurrency());
        assertEquals(250, config.scheduler().batchSize());
    }

    @Test
    void readsPasswordFileAndRemovesOnlyTrailingLineEnding() throws Exception {
        Path secret = tempDir.resolve("redis-password");
        Files.writeString(secret, "  top-secret  \r\n");

        RuntimeConfig config = RuntimeConfigLoader.load(Map.of(),
                Map.of(RuntimeConfigLoader.REDIS_PASSWORD_FILE, secret.toString()));

        assertEquals("  top-secret  ", config.redis().password());
        assertFalse(config.toString().contains("top-secret"));
        assertTrue(config.redis().toString().contains("<redacted>"));
    }

    @Test
    void rejectsConflictingOrEmptyPasswordSourcesWithoutEchoingSecret() throws Exception {
        Path secret = tempDir.resolve("redis-password");
        Files.writeString(secret, "file-secret");

        IllegalArgumentException conflict = assertThrows(IllegalArgumentException.class,
                () -> RuntimeConfigLoader.load(Map.of(), Map.of(
                        RuntimeConfigLoader.REDIS_PASSWORD, "inline-secret",
                        RuntimeConfigLoader.REDIS_PASSWORD_FILE, secret.toString())));
        assertFalse(conflict.getMessage().contains("inline-secret"));

        Files.writeString(secret, " \r\n");
        IllegalArgumentException empty = assertThrows(IllegalArgumentException.class,
                () -> RuntimeConfigLoader.load(Map.of(), Map.of(
                        RuntimeConfigLoader.REDIS_PASSWORD_FILE, secret.toString())));
        assertFalse(empty.getMessage().contains("file-secret"));
    }

    @Test
    void rejectsInaccessibleAndInvalidPasswordFiles() {
        assertThrows(IllegalArgumentException.class, () -> RuntimeConfigLoader.load(Map.of(),
                Map.of(RuntimeConfigLoader.REDIS_PASSWORD_FILE, tempDir.toString())));
        assertThrows(IllegalArgumentException.class, () -> RuntimeConfigLoader.load(Map.of(),
                Map.of(RuntimeConfigLoader.REDIS_PASSWORD_FILE, "  ")));
    }

    @Test
    void loadsApiBearerTokenFromEnvironmentAndRedactsConfiguration() {
        String token = "apiSecretToken_0123456789abcdef";
        RuntimeConfig config = RuntimeConfigLoader.load(Map.of(), Map.of(
                RuntimeConfigLoader.API_AUTH_TOKEN, token));

        assertTrue(config.apiAuthentication().enabled());
        assertTrue(config.apiAuthentication().matches(token));
        assertFalse(config.apiAuthentication().matches("short"));
        assertFalse(config.toString().contains(token));
        assertFalse(config.apiAuthentication().toString().contains(token));
    }

    @Test
    void readsApiTokenFileAndRejectsConflictingEmptyOrInvalidSources() throws Exception {
        Path secret = tempDir.resolve("api-token");
        String token = "fileApiToken_0123456789abcdef";
        Files.writeString(secret, token + "\r\n");
        RuntimeConfig config = RuntimeConfigLoader.load(Map.of(), Map.of(
                RuntimeConfigLoader.API_AUTH_TOKEN_FILE, secret.toString()));
        assertTrue(config.apiAuthentication().matches(token));
        assertFalse(config.toString().contains(token));

        IllegalArgumentException conflict = assertThrows(IllegalArgumentException.class,
                () -> RuntimeConfigLoader.load(Map.of(), Map.of(
                        RuntimeConfigLoader.API_AUTH_TOKEN, token,
                        RuntimeConfigLoader.API_AUTH_TOKEN_FILE, secret.toString())));
        assertFalse(conflict.getMessage().contains(token));

        Files.writeString(secret, "  \n");
        IllegalArgumentException empty = assertThrows(IllegalArgumentException.class,
                () -> RuntimeConfigLoader.load(Map.of(), Map.of(
                        RuntimeConfigLoader.API_AUTH_TOKEN_FILE, secret.toString())));
        assertFalse(empty.getMessage().contains(token));
        assertThrows(IllegalArgumentException.class, () -> RuntimeConfigLoader.load(Map.of(), Map.of(
                RuntimeConfigLoader.API_AUTH_TOKEN_FILE, tempDir.toString())));
        assertThrows(IllegalArgumentException.class, () -> RuntimeConfigLoader.load(Map.of(), Map.of(
                RuntimeConfigLoader.API_AUTH_TOKEN_FILE, tempDir.resolve("missing-token").toString())));
    }

    @Test
    void rejectsApiTokensOnCliAndInvalidTokensWithoutEchoingValues() {
        String token = "should-not-appear-in-errors";
        IllegalArgumentException cliFailure = assertThrows(IllegalArgumentException.class,
                () -> RuntimeConfigLoader.load(Map.of(RuntimeConfigLoader.API_AUTH_TOKEN, token), Map.of()));
        assertFalse(cliFailure.getMessage().contains(token));

        for (String invalid : new String[]{"", "   ", "token with spaces", "=="}) {
            IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
                    () -> RuntimeConfigLoader.load(Map.of(), Map.of(
                            RuntimeConfigLoader.API_AUTH_TOKEN, invalid)));
            if (!invalid.isEmpty()) assertFalse(failure.getMessage().contains(invalid));
        }
    }

    @Test
    void rejectsInvalidValuesWithoutEchoingConfiguredValue() {
        assertThrows(IllegalArgumentException.class, () -> loadEnv(RuntimeConfigLoader.REDIS_HOST, " "));
        assertThrows(IllegalArgumentException.class, () -> loadEnv(RuntimeConfigLoader.REDIS_PORT, "99999"));
        assertThrows(IllegalArgumentException.class, () -> loadEnv(RuntimeConfigLoader.API_PORT, "bad-secret-like-value"));
        assertThrows(IllegalArgumentException.class, () -> loadEnv(RuntimeConfigLoader.REDIS_COMMAND_TIMEOUT_MS, "600001"));
        assertThrows(IllegalArgumentException.class, () -> loadEnv(RuntimeConfigLoader.WORKER_CONCURRENCY, "257"));
        assertThrows(IllegalArgumentException.class, () -> loadEnv(RuntimeConfigLoader.WORKER_QUEUE, " "));
        assertThrows(IllegalArgumentException.class, () -> loadEnv(RuntimeConfigLoader.SCHEDULER_BATCH_SIZE, "10001"));
        assertThrows(IllegalArgumentException.class, () -> loadEnv(RuntimeConfigLoader.SCHEDULER_POLL_INTERVAL_MS, "0"));
    }

    @Test
    void malformedIntegerAndDurationDoNotLeakRawValuesInMessagesOrCauses() {
        assertSanitizedFailure(RuntimeConfigLoader.REDIS_PORT, "port-secret-abc");
        assertSanitizedFailure(RuntimeConfigLoader.REDIS_COMMAND_TIMEOUT_MS, "timeout-secret-xyz");
    }

    @Test
    void durationLimitsAreAppliedBySettingAtConfigurationLoad() {
        assertThrows(IllegalArgumentException.class, () -> loadEnv(
                RuntimeConfigLoader.REDIS_CONNECT_TIMEOUT_MS, "300001"));
        assertThrows(IllegalArgumentException.class, () -> loadEnv(
                RuntimeConfigLoader.REDIS_COMMAND_TIMEOUT_MS, "300001"));
        assertThrows(IllegalArgumentException.class, () -> loadEnv(
                RuntimeConfigLoader.SCHEDULER_POLL_INTERVAL_MS, "300001"));
        assertEquals(Duration.ofMinutes(5), loadEnv(
                RuntimeConfigLoader.REDIS_CONNECT_TIMEOUT_MS, "300000").redis().connectTimeout());
        assertEquals(Duration.ofMinutes(10), loadEnv(
                RuntimeConfigLoader.WORKER_SHUTDOWN_TIMEOUT_MS, "600000").worker().shutdownTimeout());
        assertThrows(IllegalArgumentException.class, () -> loadEnv(
                RuntimeConfigLoader.WORKER_SHUTDOWN_TIMEOUT_MS, "600001"));
    }

    private static void assertSanitizedFailure(String key, String rawValue) {
        IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
                () -> loadEnv(key, rawValue));
        for (Throwable current = failure; current != null; current = current.getCause()) {
            assertFalse(current.getMessage() != null && current.getMessage().contains(rawValue));
        }
        assertNull(failure.getCause());
    }

    private static RuntimeConfig loadEnv(String name, String value) {
        return RuntimeConfigLoader.load(Map.of(), Map.of(name, value));
    }
}
