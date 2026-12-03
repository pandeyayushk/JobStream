package io.github.pandeyayushk.jobstream.config;

import java.util.Objects;

/** Complete immutable configuration snapshot shared by process composition roots. */
public record RuntimeConfig(
        RedisConfig redis,
        ApiConfig api,
        WorkerRuntimeConfig worker,
        SchedulerRuntimeConfig scheduler
) {
    public RuntimeConfig {
        Objects.requireNonNull(redis, "Redis config cannot be null");
        Objects.requireNonNull(api, "API config cannot be null");
        Objects.requireNonNull(worker, "Worker config cannot be null");
        Objects.requireNonNull(scheduler, "Scheduler config cannot be null");
    }

    public static RuntimeConfig defaults() {
        return RuntimeConfigLoader.load();
    }

    public static RuntimeConfig defaults(RedisConfig redis) {
        return new RuntimeConfig(redis, ApiConfig.defaults(), WorkerRuntimeConfig.defaults(),
                SchedulerRuntimeConfig.defaults());
    }
}
