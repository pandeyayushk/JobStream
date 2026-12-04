package io.github.pandeyayushk.jobstream.cli.command;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class JobCommandPayloadTest {
    @TempDir
    Path temporaryDirectory;

    @Test
    void readsAndParsesUtf8PayloadFileIncludingPathsWithSpaces() throws Exception {
        Path file = temporaryDirectory.resolve("job payload.json");
        Files.writeString(file, "{\"message\":\"hello\",\"enabled\":true}", StandardCharsets.UTF_8);

        String json = JobCommand.SubmitCommand.resolvePayloadJson(null, file);
        Map<String, Object> payload = JobCommand.SubmitCommand.parsePayload(json);

        assertEquals("hello", payload.get("message"));
        assertEquals(true, payload.get("enabled"));
    }

    @Test
    void requiresExactlyOnePayloadSource() {
        assertThrows(IllegalArgumentException.class,
                () -> JobCommand.SubmitCommand.resolvePayloadJson(null, null));
        assertThrows(IllegalArgumentException.class,
                () -> JobCommand.SubmitCommand.resolvePayloadJson("{}", Path.of("payload.json")));
    }

    @Test
    void unreadablePayloadFileReportsUsageError() {
        assertThrows(IllegalArgumentException.class, () -> JobCommand.SubmitCommand.resolvePayloadJson(
                null, temporaryDirectory.resolve("missing payload.json")));
    }
}
