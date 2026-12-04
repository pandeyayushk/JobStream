package io.github.pandeyayushk.jobstream.runtime;

import io.github.pandeyayushk.jobstream.config.RuntimeConfig;
import io.github.pandeyayushk.jobstream.config.RedisConfig;
import io.github.pandeyayushk.jobstream.executor.DefaultExecutorRegistry;
import io.github.pandeyayushk.jobstream.executor.JobExecutorProvider;
import io.github.pandeyayushk.jobstream.executor.JobExecutorRegistration;
import io.github.pandeyayushk.jobstream.worker.WorkerStatus;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.RedisClient;

import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class WorkerProcessCompositionTest {
    private static final String SERVICE = "META-INF/services/" + JobExecutorProvider.class.getName();

    @Test
    void providerRegistryLoadsExplicitHandlersAndRejectsDuplicates() throws Exception {
        Path root = Files.createTempDirectory("jobstream-executors");
        try {
            writeService(root, FirstProvider.class.getName());
            try (URLClassLoader loader = new URLClassLoader(new java.net.URL[]{root.toUri().toURL()},
                    getClass().getClassLoader())) {
                assertEquals(1, WorkerProcessComposition.loadExecutorRegistry(loader).size());
            }

            writeService(root, FirstProvider.class.getName() + System.lineSeparator()
                    + DuplicateProvider.class.getName());
            try (URLClassLoader loader = new URLClassLoader(new java.net.URL[]{root.toUri().toURL()},
                    getClass().getClassLoader())) {
                assertThrows(IllegalArgumentException.class,
                        () -> WorkerProcessComposition.loadExecutorRegistry(loader));
            }
        } finally {
            deleteTree(root);
        }
    }

    @Test
    void missingOrEmptyProviderConfigurationFailsClearly() throws Exception {
        Path root = Files.createTempDirectory("jobstream-no-executors");
        try (URLClassLoader loader = new URLClassLoader(new java.net.URL[]{root.toUri().toURL()},
                ClassLoader.getPlatformClassLoader())) {
            IllegalStateException missing = assertThrows(IllegalStateException.class,
                    () -> WorkerProcessComposition.loadExecutorRegistry(loader));
            assertTrue(missing.getMessage().contains("No JobExecutorProvider"));
        } finally {
            deleteTree(root);
        }
        assertThrows(IllegalStateException.class,
                () -> WorkerProcessComposition.open(RuntimeConfig.defaults(), new DefaultExecutorRegistry()));
    }

    @Test
    void compositionOwnsExactlyOneClientAndClosesItOnce() {
        RedisClient client = RedisClient.create("localhost", 6379);
        AtomicInteger created = new AtomicInteger();
        AtomicInteger closed = new AtomicInteger();
        AtomicReference<RedisClient> checked = new AtomicReference<>();
        DefaultExecutorRegistry registry = new DefaultExecutorRegistry();
        registry.register("test", ignored -> io.github.pandeyayushk.jobstream.executor.ExecutionResult.success());

        WorkerProcessComposition composition = WorkerProcessComposition.open(RuntimeConfig.defaults(
                        new RedisConfig("localhost", 6379)), config -> {
                    created.incrementAndGet();
                    assertEquals("localhost", config.host());
                    return client;
                }, checked::set, registry, ignored -> {
                    closed.incrementAndGet();
                    client.close();
                });

        assertEquals(1, created.get());
        assertSame(client, checked.get());
        assertEquals(WorkerStatus.STOPPED, composition.worker().status());
        composition.close();
        composition.close();
        assertEquals(1, closed.get());
    }

    @Test
    void failedConnectivityCheckClosesTheCreatedClient() {
        RedisClient client = RedisClient.create("localhost", 6379);
        AtomicInteger closes = new AtomicInteger();
        DefaultExecutorRegistry registry = new DefaultExecutorRegistry();
        registry.register("test", ignored -> io.github.pandeyayushk.jobstream.executor.ExecutionResult.success());

        IllegalStateException failure = assertThrows(IllegalStateException.class,
                () -> WorkerProcessComposition.open(RuntimeConfig.defaults(new RedisConfig("localhost", 6379)),
                        ignored -> client, ignored -> { throw new IllegalStateException("probe failed"); },
                        registry, ignored -> { closes.incrementAndGet(); client.close(); }));
        assertEquals("probe failed", failure.getMessage());
        assertEquals(1, closes.get());
    }

    private static void writeService(Path root, String names) throws Exception {
        Path file = root.resolve(SERVICE);
        Files.createDirectories(file.getParent());
        Files.writeString(file, names);
    }

    private static void deleteTree(Path root) throws Exception {
        if (!Files.exists(root)) return;
        try (var paths = Files.walk(root)) {
            for (Path path : paths.sorted(java.util.Comparator.reverseOrder()).toList()) Files.deleteIfExists(path);
        }
    }

    public static class FirstProvider implements JobExecutorProvider {
        public FirstProvider() { }
        @Override public java.util.Collection<JobExecutorRegistration> executors() {
            return List.of(new JobExecutorRegistration("mail", ignored ->
                    io.github.pandeyayushk.jobstream.executor.ExecutionResult.success()));
        }
    }

    public static class DuplicateProvider implements JobExecutorProvider {
        public DuplicateProvider() { }
        @Override public java.util.Collection<JobExecutorRegistration> executors() {
            return List.of(new JobExecutorRegistration("mail", ignored ->
                    io.github.pandeyayushk.jobstream.executor.ExecutionResult.success()));
        }
    }
}
