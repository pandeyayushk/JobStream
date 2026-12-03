package io.github.pandeyayushk.jobstream.config;

import java.util.Objects;

/** Complete immutable configuration snapshot shared by process composition roots. */
public record RuntimeConfig(
        RedisConfig redis,
        ApiConfig api,
        ApiAuthenticationConfig apiAuthentication,
        WorkerRuntimeConfig worker,
        SchedulerRuntimeConfig scheduler
) {
    public RuntimeConfig {
        Objects.requireNonNull(redis, "Redis config cannot be null");
        Objects.requireNonNull(api, "API config cannot be null");
        Objects.requireNonNull(apiAuthentication, "API authentication config cannot be null");
        Objects.requireNonNull(worker, "Worker config cannot be null");
        Objects.requireNonNull(scheduler, "Scheduler config cannot be null");
    }

    public RuntimeConfig(RedisConfig redis, ApiConfig api, WorkerRuntimeConfig worker,
                         SchedulerRuntimeConfig scheduler) {
        this(redis, api, ApiAuthenticationConfig.disabled(), worker, scheduler);
    }

    public static RuntimeConfig defaults() {
        return RuntimeConfigLoader.load();
    }

    public static RuntimeConfig defaults(RedisConfig redis) {
        return new RuntimeConfig(redis, ApiConfig.defaults(), ApiAuthenticationConfig.disabled(),
                WorkerRuntimeConfig.defaults(), SchedulerRuntimeConfig.defaults());
    }
}
