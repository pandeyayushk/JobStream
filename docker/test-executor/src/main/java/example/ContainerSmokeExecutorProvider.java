package example;

import io.github.pandeyayushk.jobstream.executor.ExecutionResult;
import io.github.pandeyayushk.jobstream.executor.JobExecutorProvider;
import io.github.pandeyayushk.jobstream.executor.JobExecutorRegistration;

import java.util.Collection;
import java.util.List;

/** Test-only provider for verifying Worker ServiceLoader behavior in a real container. */
public final class ContainerSmokeExecutorProvider implements JobExecutorProvider {
    @Override
    public Collection<JobExecutorRegistration> executors() {
        return List.of(new JobExecutorRegistration("container-smoke", job -> ExecutionResult.success()));
    }
}
