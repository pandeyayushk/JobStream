package example.resend;

import io.github.pandeyayushk.jobstream.executor.JobExecutorProvider;
import io.github.pandeyayushk.jobstream.executor.JobExecutorRegistration;
import io.github.pandeyayushk.jobstream.executor.JobInputType;
import org.junit.jupiter.api.Test;

import java.util.ServiceLoader;

import static org.junit.jupiter.api.Assertions.*;

class ResendJobExecutorProviderTest {
    @Test
    void serviceLoaderDiscoversEmailJobAndWizardMetadata() {
        JobExecutorProvider provider = ServiceLoader.load(JobExecutorProvider.class)
                .stream()
                .map(ServiceLoader.Provider::get)
                .filter(ResendJobExecutorProvider.class::isInstance)
                .findFirst()
                .orElseThrow();

        assertEquals(1, provider.executors().size());
        JobExecutorRegistration registration = provider.executors().iterator().next();
        assertEquals("email.send", registration.jobType());
        assertTrue(registration.inputDefinition().isPresent());
        var definition = registration.inputDefinition().orElseThrow();
        assertEquals("Send Email", definition.displayName());
        assertEquals(java.util.List.of("to", "subject", "text", "html"),
                definition.fields().stream().map(field -> field.key()).toList());
        assertTrue(definition.fields().get(0).required());
        assertTrue(definition.fields().get(1).required());
        assertFalse(definition.fields().get(2).required());
        assertFalse(definition.fields().get(3).required());
        assertEquals(JobInputType.MULTILINE, definition.fields().get(2).type());
        assertEquals(JobInputType.MULTILINE, definition.fields().get(3).type());
    }
}
