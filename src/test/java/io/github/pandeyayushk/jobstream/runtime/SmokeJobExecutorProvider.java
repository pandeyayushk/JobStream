package io.github.pandeyayushk.jobstream.runtime;

import io.github.pandeyayushk.jobstream.executor.ExecutionResult;
import io.github.pandeyayushk.jobstream.executor.JobExecutorProvider;
import io.github.pandeyayushk.jobstream.executor.JobExecutorRegistration;

import java.util.Collection;
import java.util.List;

/** Small provider used to smoke-test ServiceLoader discovery from an application plugin JAR. */
public final class SmokeJobExecutorProvider implements JobExecutorProvider {
    @Override
    public Collection<JobExecutorRegistration> executors() {
        return List.of(new JobExecutorRegistration("smoke", ignored -> ExecutionResult.success()));
    }
}
