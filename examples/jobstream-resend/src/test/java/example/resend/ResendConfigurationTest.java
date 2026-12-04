package example.resend;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class ResendConfigurationTest {
    @TempDir
    Path temp;

    @Test
    void environmentOverridesFileValuesAndTimeoutIsParsed() throws Exception {
        Path file = temp.resolve(".env");
        Files.writeString(file, "RESEND_API_KEY=file-secret\nRESEND_FROM=sender@example.test\nRESEND_HTTP_TIMEOUT_SECONDS=25\n");

        ResendConfiguration config = ResendConfiguration.load(Map.of(
                "RESEND_API_KEY", "environment-secret",
                "RESEND_HTTP_TIMEOUT_SECONDS", "8"), file, true);

        assertEquals("environment-secret", config.apiKey());
        assertEquals("sender@example.test", config.from());
        assertEquals(Duration.ofSeconds(8), config.timeout());
        assertFalse(config.toString().contains("environment-secret"));
    }

    @Test
    void quotedEnvFileValuesAreRead() throws Exception {
        Path file = temp.resolve(".env");
        Files.writeString(file, "RESEND_API_KEY='file-secret'\nRESEND_FROM=\"Mail Team <sender@example.test>\"\n");

        ResendConfiguration config = ResendConfiguration.load(Map.of(), file, true);

        assertEquals("file-secret", config.apiKey());
        assertEquals("Mail Team <sender@example.test>", config.from());
        assertEquals(Duration.ofSeconds(15), config.timeout());
    }

    @Test
    void missingKeyAndPlaceholderFailWithoutEchoingSecretValues() throws Exception {
        Path file = temp.resolve(".env");
        Files.writeString(file, "RESEND_API_KEY=re_replace_with_your_actual_key\nRESEND_FROM=sender@example.test\n");
        ResendConfigurationException failure = assertThrows(ResendConfigurationException.class,
                () -> ResendConfiguration.load(Map.of(), file, true));
        assertTrue(failure.getMessage().contains("RESEND_API_KEY"));
        assertFalse(failure.getMessage().contains("re_replace_with_your_actual_key"));
        assertNull(failure.getCause());
    }

    @Test
    void missingSenderAndInvalidTimeoutHaveSafeMessages() throws Exception {
        Path noSender = temp.resolve("no-sender.env");
        Files.writeString(noSender, "RESEND_API_KEY=real-looking-test-key\n");
        ResendConfigurationException senderFailure = assertThrows(ResendConfigurationException.class,
                () -> ResendConfiguration.load(Map.of(), noSender, true));
        assertTrue(senderFailure.getMessage().contains("RESEND_FROM"));
        assertFalse(senderFailure.getMessage().contains("real-looking-test-key"));

        Path invalidTimeout = temp.resolve("timeout.env");
        Files.writeString(invalidTimeout,
                "RESEND_API_KEY=test-key\nRESEND_FROM=sender@example.test\nRESEND_HTTP_TIMEOUT_SECONDS=not-a-number\n");
        ResendConfigurationException timeoutFailure = assertThrows(ResendConfigurationException.class,
                () -> ResendConfiguration.load(Map.of(), invalidTimeout, true));
        assertTrue(timeoutFailure.getMessage().contains("RESEND_HTTP_TIMEOUT_SECONDS"));
        assertFalse(timeoutFailure.getMessage().contains("not-a-number"));
    }

    @Test
    void explicitMissingFileFailsClearly() {
        ResendConfigurationException failure = assertThrows(ResendConfigurationException.class,
                () -> ResendConfiguration.load(Map.of(), temp.resolve("missing.env"), true));
        assertTrue(failure.getMessage().contains("environment file"));
    }

    @Test
    void defaultFileDiscoveryUsesPluginLocationNotCurrentDirectory() throws Exception {
        Path repo = temp.resolve("checkout with spaces");
        Path plugin = repo.resolve("plugins/jobstream-resend-example.jar");
        Path config = repo.resolve("examples/jobstream-resend/.env");
        Files.createDirectories(plugin.getParent());
        Files.createDirectories(config.getParent());
        Files.writeString(config, "RESEND_API_KEY=test-key\nRESEND_FROM=sender@example.test\n");

        assertEquals(config, ResendConfiguration.findDefaultEnvFile(plugin.toUri().toString()).orElseThrow());
    }

    @Test
    void runningFromPluginClassesFindsTheExampleEnvFile() throws Exception {
        String codeLocation = ResendConfiguration.class.getProtectionDomain().getCodeSource().getLocation().toString();
        Path discovered = ResendConfiguration.findDefaultEnvFile(codeLocation).orElseThrow();
        assertTrue(discovered.endsWith(Path.of("examples", "jobstream-resend", ".env")), discovered.toString());
        assertTrue(Files.isRegularFile(discovered));
    }

    @Test
    void invalidFromAddressIsRejected() throws Exception {
        Path file = temp.resolve(".env");
        Files.writeString(file, "RESEND_API_KEY=test-key\nRESEND_FROM=not-an-address\n");
        assertTrue(assertThrows(ResendConfigurationException.class,
                () -> ResendConfiguration.load(Map.of(), file, true)).getMessage().contains("sender email"));
    }
}
