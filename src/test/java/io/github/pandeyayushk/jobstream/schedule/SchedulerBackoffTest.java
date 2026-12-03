package io.github.pandeyayushk.jobstream.schedule;

import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.*;

class SchedulerBackoffTest {
    @Test
    void growsExponentiallyToBoundAndAppliesEqualJitter() {
        SchedulerBackoff backoff = new SchedulerBackoff(Duration.ofMillis(100), () -> 1.0);

        assertEquals(Duration.ofMillis(100), backoff.delayForFailure(1));
        assertEquals(Duration.ofMillis(200), backoff.delayForFailure(2));
        assertEquals(Duration.ofMillis(400), backoff.delayForFailure(3));
        assertEquals(SchedulerBackoff.MAX_DELAY, backoff.delayForFailure(20));
    }

    @Test
    void jitterStaysWithinHalfToFullExponentialCeiling() {
        SchedulerBackoff low = new SchedulerBackoff(Duration.ofMillis(101), () -> 0.0);
        SchedulerBackoff high = new SchedulerBackoff(Duration.ofMillis(101), () -> 1.0);

        assertEquals(Duration.ofMillis(51), low.delayForFailure(1));
        assertEquals(Duration.ofMillis(101), high.delayForFailure(1));
        assertThrows(IllegalStateException.class,
                () -> new SchedulerBackoff(Duration.ofMillis(10), () -> 2.0).delayForFailure(1));
    }
}
