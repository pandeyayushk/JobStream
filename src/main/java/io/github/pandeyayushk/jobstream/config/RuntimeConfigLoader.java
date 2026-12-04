package io.github.pandeyayushk.jobstream.config;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;

/** Loads a validated configuration snapshot with CLI > environment > default precedence. */
public final class RuntimeConfigLoader {
    public static final String REDIS_HOST = "JOBSTREAM_REDIS_HOST";
    public static final String REDIS_PORT = "JOBSTREAM_REDIS_PORT";
    public static final String REDIS_PASSWORD = "JOBSTREAM_REDIS_PASSWORD";
    public static final String REDIS_PASSWORD_FILE = "JOBSTREAM_REDIS_PASSWORD_FILE";
    public static final String REDIS_CONNECT_TIMEOUT_MS = "JOBSTREAM_REDIS_CONNECT_TIMEOUT_MS";
    public static final String REDIS_COMMAND_TIMEOUT_MS = "JOBSTREAM_REDIS_COMMAND_TIMEOUT_MS";
    public static final String API_BIND_ADDRESS = "JOBSTREAM_API_BIND_ADDRESS";
    public static final String API_PORT = "JOBSTREAM_API_PORT";
    public static final String API_AUTH_TOKEN = "JOBSTREAM_API_AUTH_TOKEN";
    public static final String API_AUTH_TOKEN_FILE = "JOBSTREAM_API_AUTH_TOKEN_FILE";
    public static final String WORKER_QUEUE = "JOBSTREAM_WORKER_QUEUE";
    public static final String WORKER_CONCURRENCY = "JOBSTREAM_WORKER_CONCURRENCY";
    public static final String WORKER_SHUTDOWN_TIMEOUT_MS = "JOBSTREAM_WORKER_SHUTDOWN_TIMEOUT_MS";
    public static final String SCHEDULER_POLL_INTERVAL_MS = "JOBSTREAM_SCHEDULER_POLL_INTERVAL_MS";
    public static final String SCHEDULER_BATCH_SIZE = "JOBSTREAM_SCHEDULER_BATCH_SIZE";

    private static final int DEFAULT_REDIS_PORT = 6379;

    private RuntimeConfigLoader() { }

    public static RuntimeConfig load() {
        return load(Map.of(), System.getenv());
    }

    /**
     * CLI overrides use the same canonical names as environment keys. Passwords intentionally
     * cannot be supplied by CLI and must use the environment or a secret file.
     */
    public static RuntimeConfig load(Map<String, String> cli, Map<String, String> environment) {
        Objects.requireNonNull(cli, "CLI overrides cannot be null");
        Objects.requireNonNull(environment, "Environment cannot be null");
        if (cli.containsKey(API_AUTH_TOKEN) || cli.containsKey(API_AUTH_TOKEN_FILE)) {
            throw new IllegalArgumentException("API authentication secrets cannot be configured on the command line");
        }

        String host = selected(cli, environment, REDIS_HOST, "localhost");
        int port = integer(selected(cli, environment, REDIS_PORT, Integer.toString(DEFAULT_REDIS_PORT)), REDIS_PORT);
        if (port < 1 || port > 65535) {
            throw new IllegalArgumentException("Redis port is outside TCP range");
        }
        Duration connectTimeout = millis(selected(cli, environment, REDIS_CONNECT_TIMEOUT_MS,
                Long.toString(RedisConfig.DEFAULT_CONNECT_TIMEOUT.toMillis())), REDIS_CONNECT_TIMEOUT_MS,
                Duration.ofMinutes(5));
        Duration commandTimeout = millis(selected(cli, environment, REDIS_COMMAND_TIMEOUT_MS,
                Long.toString(RedisConfig.DEFAULT_COMMAND_TIMEOUT.toMillis())), REDIS_COMMAND_TIMEOUT_MS,
                Duration.ofMinutes(5));
        String password = password(environment);

        String apiAddress = selected(cli, environment, API_BIND_ADDRESS, ApiConfig.DEFAULT_BIND_ADDRESS);
        int apiPort = integer(selected(cli, environment, API_PORT, Integer.toString(ApiConfig.DEFAULT_PORT)), API_PORT);
        ApiAuthenticationConfig apiAuthentication = apiAuthentication(environment);
        String queue = selected(cli, environment, WORKER_QUEUE, "default");
        int concurrency = integer(selected(cli, environment, WORKER_CONCURRENCY,
                Integer.toString(WorkerRuntimeConfig.DEFAULT_CONCURRENCY)), WORKER_CONCURRENCY);
        Duration shutdownTimeout = millis(selected(cli, environment, WORKER_SHUTDOWN_TIMEOUT_MS,
                Long.toString(WorkerRuntimeConfig.DEFAULT_SHUTDOWN_TIMEOUT.toMillis())), WORKER_SHUTDOWN_TIMEOUT_MS,
                Duration.ofMinutes(10));
        Duration pollInterval = millis(selected(cli, environment, SCHEDULER_POLL_INTERVAL_MS,
                Long.toString(SchedulerRuntimeConfig.DEFAULT_POLL_INTERVAL.toMillis())), SCHEDULER_POLL_INTERVAL_MS,
                Duration.ofMinutes(5));
        int batchSize = integer(selected(cli, environment, SCHEDULER_BATCH_SIZE,
                Integer.toString(SchedulerRuntimeConfig.DEFAULT_BATCH_SIZE)), SCHEDULER_BATCH_SIZE);

        try {
            RedisConfig redis = new RedisConfig(host, port, password, connectTimeout, commandTimeout);
            ApiConfig apiDefaults = ApiConfig.defaults();
            ApiConfig api = new ApiConfig(apiAddress, apiPort, apiDefaults.maxRequestBodyBytes(),
                    apiDefaults.executorThreads(), apiDefaults.executorQueueCapacity());
            WorkerRuntimeConfig worker = new WorkerRuntimeConfig(queue, concurrency, shutdownTimeout);
            SchedulerRuntimeConfig scheduler = new SchedulerRuntimeConfig(pollInterval, batchSize);
            return new RuntimeConfig(redis, api, apiAuthentication, worker, scheduler);
        } catch (IllegalArgumentException e) {
            // Validation messages name a setting, never echo its configured value.
            throw e;
        }
    }

    private static ApiAuthenticationConfig apiAuthentication(Map<String, String> environment) {
        boolean directSet = environment.containsKey(API_AUTH_TOKEN);
        boolean fileSet = environment.containsKey(API_AUTH_TOKEN_FILE);
        if (directSet && fileSet) {
            throw new IllegalArgumentException("Configure only one of " + API_AUTH_TOKEN
                    + " and " + API_AUTH_TOKEN_FILE);
        }
        if (directSet) {
            String token = environment.get(API_AUTH_TOKEN);
            if (token == null || token.isBlank()) {
                throw new IllegalArgumentException(API_AUTH_TOKEN + " must not be empty when configured");
            }
            try {
                return ApiAuthenticationConfig.bearerToken(token);
            } catch (IllegalArgumentException invalid) {
                throw new IllegalArgumentException(API_AUTH_TOKEN + " must contain a valid bearer token");
            }
        }
        if (!fileSet) return ApiAuthenticationConfig.disabled();

        String configuredPath = environment.get(API_AUTH_TOKEN_FILE);
        if (configuredPath == null || configuredPath.isBlank()) {
            throw new IllegalArgumentException(API_AUTH_TOKEN_FILE + " must name a readable file");
        }
        final String token;
        try {
            Path path = Path.of(configuredPath);
            if (!Files.isRegularFile(path) || !Files.isReadable(path)) {
                throw new IllegalArgumentException(API_AUTH_TOKEN_FILE + " must name a readable regular file");
            }
            token = trimFinalLineEnding(Files.readString(path, StandardCharsets.UTF_8));
        } catch (IOException | SecurityException failure) {
            throw new IllegalArgumentException("Unable to read " + API_AUTH_TOKEN_FILE);
        } catch (java.nio.file.InvalidPathException failure) {
            throw new IllegalArgumentException(API_AUTH_TOKEN_FILE + " is not a valid path");
        }
        if (token.isBlank()) throw new IllegalArgumentException(API_AUTH_TOKEN_FILE + " contains an empty secret");
        try {
            return ApiAuthenticationConfig.bearerToken(token);
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException(API_AUTH_TOKEN_FILE + " does not contain a valid bearer token");
        }
    }

    private static String password(Map<String, String> environment) {
        boolean directSet = environment.containsKey(REDIS_PASSWORD);
        boolean fileSet = environment.containsKey(REDIS_PASSWORD_FILE);
        if (directSet && fileSet) {
            throw new IllegalArgumentException("Configure only one of " + REDIS_PASSWORD + " and " + REDIS_PASSWORD_FILE);
        }
        if (directSet) {
            String value = environment.get(REDIS_PASSWORD);
            if (value == null || value.isBlank()) {
                throw new IllegalArgumentException(REDIS_PASSWORD + " must not be empty when configured");
            }
            return value;
        }
        if (!fileSet) return null;

        String configuredPath = environment.get(REDIS_PASSWORD_FILE);
        if (configuredPath == null || configuredPath.isBlank()) {
            throw new IllegalArgumentException(REDIS_PASSWORD_FILE + " must name a readable file");
        }
        final String value;
        try {
            Path path = Path.of(configuredPath);
            if (!Files.isRegularFile(path)) {
                throw new IllegalArgumentException(REDIS_PASSWORD_FILE + " must name a readable regular file");
            }
            value = trimFinalLineEnding(Files.readString(path, StandardCharsets.UTF_8));
        } catch (IOException | SecurityException e) {
            throw new IllegalArgumentException("Unable to read " + REDIS_PASSWORD_FILE, e);
        } catch (java.nio.file.InvalidPathException e) {
            throw new IllegalArgumentException(REDIS_PASSWORD_FILE + " is not a valid path", e);
        }
        if (value.isBlank()) {
            throw new IllegalArgumentException(REDIS_PASSWORD_FILE + " contains an empty secret");
        }
        return value;
    }

    private static String trimFinalLineEnding(String value) {
        if (value.endsWith("\r\n")) return value.substring(0, value.length() - 2);
        if (value.endsWith("\n") || value.endsWith("\r")) return value.substring(0, value.length() - 1);
        return value;
    }

    private static String selected(Map<String, String> cli, Map<String, String> environment,
                                   String key, String defaultValue) {
        if (cli.containsKey(key)) return requireConfigured(cli.get(key), key);
        if (environment.containsKey(key)) return requireConfigured(environment.get(key), key);
        return defaultValue;
    }

    private static String requireConfigured(String value, String key) {
        if (value == null || value.isBlank()) throw new IllegalArgumentException(key + " must not be blank");
        return value;
    }

    private static int integer(String value, String key) {
        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException ignored) {
            throw new IllegalArgumentException(key + " must be a valid integer");
        }
    }

    private static Duration millis(String value, String key, Duration maximum) {
        long maximumMillis = maximum.toMillis();
        try {
            long parsed = Long.parseLong(value);
            if (parsed < 1 || parsed > maximumMillis) {
                throw durationRangeError(key, maximumMillis);
            }
            return Duration.ofMillis(parsed);
        } catch (NumberFormatException ignored) {
            throw new IllegalArgumentException(key + " must be a whole number of milliseconds");
        }
    }

    private static IllegalArgumentException durationRangeError(String key, long maximumMillis) {
        return new IllegalArgumentException(key + " must be between 1 and " + maximumMillis + " milliseconds");
    }
}
