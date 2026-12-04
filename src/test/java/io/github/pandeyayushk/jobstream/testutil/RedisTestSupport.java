package io.github.pandeyayushk.jobstream.testutil;

import io.github.pandeyayushk.jobstream.cli.JobStreamCli;
import io.github.pandeyayushk.jobstream.config.RuntimeConfigLoader;
import redis.clients.jedis.RedisClient;
import redis.clients.jedis.params.ScanParams;
import redis.clients.jedis.resps.ScanResult;

import java.net.InetAddress;
import java.net.URI;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Helpers for explicitly configured, disposable Redis integration-test services. */
public final class RedisTestSupport {
    private static final String TEST_URI_PROPERTY = "jobstream.test.redis.uri";
    private static final String TEST_URI_ENV = "JOBSTREAM_TEST_REDIS_URI";

    private RedisTestSupport() { }

    public static String redisUri() {
        String configured = System.getProperty(TEST_URI_PROPERTY);
        if (configured == null || configured.isBlank()) configured = System.getenv(TEST_URI_ENV);
        if (configured == null || configured.isBlank()) {
            throw new IllegalStateException(TEST_URI_ENV
                    + " must point to a dedicated disposable Redis test instance");
        }
        URI uri;
        try {
            uri = URI.create(configured);
            if (!"redis".equals(uri.getScheme()) || uri.getHost() == null || uri.getPort() < 1
                    || uri.getPort() == 6379 || uri.getUserInfo() != null || uri.getQuery() != null
                    || uri.getFragment() != null
                    || !uri.getPath().isEmpty() && !uri.getPath().equals("/0")) {
                throw new IllegalArgumentException();
            }
            if (!InetAddress.getByName(uri.getHost()).isLoopbackAddress()) {
                throw new IllegalArgumentException();
            }
        } catch (Exception invalidUri) {
            throw new IllegalArgumentException(TEST_URI_ENV
                    + " must be a valid Redis URI on loopback using database 0", invalidUri);
        }
        return uri.toString();
    }

    public static String redisHost() {
        return URI.create(redisUri()).getHost();
    }

    public static int redisPort() {
        return URI.create(redisUri()).getPort();
    }

    public static String hostAndPort() {
        URI uri = URI.create(redisUri());
        return uri.getHost() + ":" + uri.getPort();
    }

    /**
     * Copies the process environment while pinning CLI Redis settings to the
     * explicitly configured disposable integration-test Redis instance.
     */
    public static Map<String, String> cliEnvironment() {
        Map<String, String> environment = new HashMap<>(System.getenv());
        environment.put(RuntimeConfigLoader.REDIS_HOST, redisHost());
        environment.put(RuntimeConfigLoader.REDIS_PORT, Integer.toString(redisPort()));
        return Map.copyOf(environment);
    }

    /** Deletes keys from the explicitly configured disposable test database without FLUSHDB. */
    public static void clearTestDatabase(RedisClient client) {
        String cursor = ScanParams.SCAN_POINTER_START;
        ScanParams params = new ScanParams().count(500);
        do {
            ScanResult<String> page = client.scan(cursor, params);
            cursor = page.getCursor();
            for (String key : page.getResult()) client.del(key);
        } while (!ScanParams.SCAN_POINTER_START.equals(cursor));
    }
}
