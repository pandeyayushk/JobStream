package io.github.pandeyayushk.jobstream.testutil;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RedisTestSupportTest {
    private static final String TEST_URI_PROPERTY = "jobstream.test.redis.uri";
    private final String previousUri = System.getProperty(TEST_URI_PROPERTY);

    @AfterEach
    void restoreUriProperty() {
        if (previousUri == null) {
            System.clearProperty(TEST_URI_PROPERTY);
        } else {
            System.setProperty(TEST_URI_PROPERTY, previousUri);
        }
    }

    @Test
    void acceptsDefaultDatabaseWithEmptyOrZeroPath() {
        System.setProperty(TEST_URI_PROPERTY, "redis://127.0.0.1:16379");
        assertEquals("redis://127.0.0.1:16379", RedisTestSupport.redisUri());

        System.setProperty(TEST_URI_PROPERTY, "redis://127.0.0.1:16379/0");
        assertEquals("redis://127.0.0.1:16379/0", RedisTestSupport.redisUri());
    }

    @Test
    void rejectsNonzeroDatabasePath() {
        System.setProperty(TEST_URI_PROPERTY, "redis://127.0.0.1:16379/1");

        IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
                RedisTestSupport::redisUri);

        assertTrue(failure.getMessage().contains("database 0"));
    }
}
