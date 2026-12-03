package io.github.pandeyayushk.jobstream.schedule;

import java.time.Duration;
import java.util.Objects;
import java.util.function.DoubleSupplier;

/** Bounded exponential retry delay with equal-jitter scaling. */
final class SchedulerBackoff {
    static final Duration MAX_DELAY = Duration.ofSeconds(30);
    private final Duration baseDelay;
    private final Duration maximumDelay;
    private final DoubleSupplier jitter;

    SchedulerBackoff(Duration baseDelay, DoubleSupplier jitter) {
        this.baseDelay = Objects.requireNonNull(baseDelay, "Base delay cannot be null");
        this.maximumDelay = baseDelay.compareTo(MAX_DELAY) > 0 ? baseDelay : MAX_DELAY;
        this.jitter = Objects.requireNonNull(jitter, "Jitter source cannot be null");
    }

    Duration delayForFailure(int consecutiveFailures) {
        if (consecutiveFailures < 1) throw new IllegalArgumentException("Failure count must be positive");
        long ceilingMillis = baseDelay.toMillis();
        long maximumMillis = maximumDelay.toMillis();
        for (int i = 1; i < consecutiveFailures && ceilingMillis < maximumMillis; i++) {
            ceilingMillis = Math.min(maximumMillis, ceilingMillis > maximumMillis / 2
                    ? maximumMillis : ceilingMillis * 2);
        }
        double sample = jitter.getAsDouble();
        if (!Double.isFinite(sample) || sample < 0 || sample > 1) {
            throw new IllegalStateException("Scheduler jitter source returned a value outside [0,1]");
        }
        long lowerMillis = (ceilingMillis + 1) / 2;
        long spread = ceilingMillis - lowerMillis;
        long delayMillis = lowerMillis + (long) (sample * spread);
        return Duration.ofMillis(Math.max(1, Math.min(ceilingMillis, delayMillis)));
    }
}
