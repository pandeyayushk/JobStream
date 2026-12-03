package io.github.pandeyayushk.jobstream.redis;

import java.time.Instant;
import java.util.Objects;

/** Validates epoch-millisecond scores without exceeding Redis Sorted Set's exact integer range. */
public final class RedisEpochMillisScore {
    public static final long MAX_EXACT_INTEGER = 1L << 53;

    private RedisEpochMillisScore() { }

    public static long fromInstant(Instant instant) {
        Objects.requireNonNull(instant, "Instant cannot be null");
        final long millis;
        try {
            millis = instant.toEpochMilli();
        } catch (ArithmeticException overflow) {
            throw new IllegalArgumentException("Instant is outside epoch-millisecond range", overflow);
        }
        return fromEpochMillis(millis);
    }

    public static long fromEpochMillis(long millis) {
        if (millis < -MAX_EXACT_INTEGER || millis > MAX_EXACT_INTEGER) {
            throw new IllegalArgumentException("Epoch-millisecond score exceeds Redis exact integer range");
        }
        return millis;
    }
}
