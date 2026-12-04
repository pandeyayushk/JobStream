package example.resend;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Loads this example plugin's settings without changing JobStream's global configuration. */
final class ResendConfiguration {
    static final String API_KEY = "RESEND_API_KEY";
    static final String FROM = "RESEND_FROM";
    static final String TIMEOUT_SECONDS = "RESEND_HTTP_TIMEOUT_SECONDS";
    static final String ENV_FILE = "JOBSTREAM_RESEND_ENV_FILE";
    static final int DEFAULT_TIMEOUT_SECONDS = 15;
    private static final int MAX_TIMEOUT_SECONDS = 300;
    private static final String KEY_PLACEHOLDER = "re_replace_with_your_actual_key";

    private final String apiKey;
    private final String from;
    private final Duration timeout;

    ResendConfiguration(String apiKey, String from, Duration timeout) {
        this.apiKey = apiKey;
        this.from = from;
        this.timeout = timeout;
    }

    static ResendConfiguration load() {
        Map<String, String> environment = System.getenv();
        String explicitFile = environment.get(ENV_FILE);
        if (explicitFile != null && !explicitFile.isBlank()) {
            try {
                return load(environment, Path.of(explicitFile).toAbsolutePath().normalize(), true);
            } catch (java.nio.file.InvalidPathException invalidPath) {
                throw new ResendConfigurationException(ENV_FILE + " must contain a valid file path.");
            }
        }
        return load(environment, findDefaultEnvFile(ResendConfiguration.class.getProtectionDomain()
                .getCodeSource().getLocation().toString()).orElse(null), false);
    }

    static ResendConfiguration load(Map<String, String> environment, Path envFile, boolean explicitFile) {
        Map<String, String> values = new HashMap<>();
        if (envFile != null) {
            if (!Files.isRegularFile(envFile)) {
                if (explicitFile) throw new ResendConfigurationException("Configured Resend environment file is unavailable.");
            } else {
                values.putAll(readEnvFile(envFile));
            }
        }
        for (String name : List.of(API_KEY, FROM, TIMEOUT_SECONDS)) {
            if (environment.containsKey(name)) values.put(name, environment.get(name));
        }

        String key = values.get(API_KEY);
        if (key == null || key.isBlank() || key.equalsIgnoreCase(KEY_PLACEHOLDER)) {
            throw new ResendConfigurationException(API_KEY + " is missing or still has the example placeholder.");
        }
        if (key.chars().anyMatch(Character::isWhitespace)) {
            throw new ResendConfigurationException(API_KEY + " contains invalid whitespace.");
        }

        String from = values.get(FROM);
        if (from == null || from.isBlank()) {
            throw new ResendConfigurationException(FROM + " is required and must be an allowed Resend sender address.");
        }
        if (from.indexOf('\r') >= 0 || from.indexOf('\n') >= 0 || !containsEmailAddress(from)) {
            throw new ResendConfigurationException(FROM + " must contain a valid sender email address.");
        }

        int timeoutSeconds = DEFAULT_TIMEOUT_SECONDS;
        String timeoutSetting = values.get(TIMEOUT_SECONDS);
        if (timeoutSetting != null) {
            try {
                timeoutSeconds = Integer.parseInt(timeoutSetting.trim());
            } catch (NumberFormatException invalid) {
                throw new ResendConfigurationException(TIMEOUT_SECONDS + " must be an integer from 1 to "
                        + MAX_TIMEOUT_SECONDS + ".");
            }
            if (timeoutSeconds < 1 || timeoutSeconds > MAX_TIMEOUT_SECONDS) {
                throw new ResendConfigurationException(TIMEOUT_SECONDS + " must be from 1 to "
                        + MAX_TIMEOUT_SECONDS + " seconds.");
            }
        }
        return new ResendConfiguration(key, from, Duration.ofSeconds(timeoutSeconds));
    }

    static Optional<Path> findDefaultEnvFile(String codeLocation) {
        try {
            Path origin = Path.of(java.net.URI.create(codeLocation)).toAbsolutePath().normalize();
            if (!Files.isDirectory(origin)) origin = origin.getParent();
            for (Path parent = origin; parent != null; parent = parent.getParent()) {
                Path repositoryExample = parent.resolve("examples/jobstream-resend/.env");
                if (Files.isRegularFile(repositoryExample)) return Optional.of(repositoryExample);
                Path pluginProjectFile = parent.resolve(".env");
                if (Files.isRegularFile(pluginProjectFile) && Files.isRegularFile(parent.resolve("pom.xml"))) {
                    return Optional.of(pluginProjectFile);
                }
            }
            return Optional.empty();
        } catch (IllegalArgumentException | SecurityException invalidLocation) {
            return Optional.empty();
        }
    }

    private static Map<String, String> readEnvFile(Path file) {
        List<String> lines;
        try {
            lines = Files.readAllLines(file);
        } catch (IOException | SecurityException unreadable) {
            throw new ResendConfigurationException("Unable to read the configured Resend environment file.");
        }
        Map<String, String> values = new HashMap<>();
        for (int index = 0; index < lines.size(); index++) {
            String line = lines.get(index).trim();
            if (line.isEmpty() || line.startsWith("#")) continue;
            if (line.startsWith("export ")) line = line.substring("export ".length()).trim();
            int separator = line.indexOf('=');
            if (separator <= 0) {
                throw new ResendConfigurationException("Malformed Resend environment file at line " + (index + 1) + ".");
            }
            String name = line.substring(0, separator).trim();
            String value = line.substring(separator + 1).trim();
            if (!name.matches("[A-Za-z_][A-Za-z0-9_]*")) {
                throw new ResendConfigurationException("Malformed Resend environment variable name at line "
                        + (index + 1) + ".");
            }
            if (value.length() >= 2 && ((value.startsWith("\"") && value.endsWith("\""))
                    || (value.startsWith("'") && value.endsWith("'")))) {
                value = value.substring(1, value.length() - 1);
            }
            values.put(name, value);
        }
        return values;
    }

    private static boolean containsEmailAddress(String value) {
        String address = value;
        int open = value.lastIndexOf('<');
        int close = value.lastIndexOf('>');
        if (open >= 0 || close >= 0) {
            if (open < 0 || close != value.length() - 1 || close <= open + 1) return false;
            address = value.substring(open + 1, close);
        }
        return address.matches("[^\\s@<>]+@[^\\s@<>]+\\.[^\\s@<>]+");
    }

    String apiKey() { return apiKey; }
    String from() { return from; }
    Duration timeout() { return timeout; }
}
