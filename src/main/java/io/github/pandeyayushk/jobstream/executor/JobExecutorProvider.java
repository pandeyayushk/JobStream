package io.github.pandeyayushk.jobstream.executor;

import java.util.Collection;

/** ServiceLoader contract for applications that provide concrete Job handlers. */
public interface JobExecutorProvider {
    Collection<JobExecutorRegistration> executors();
}
