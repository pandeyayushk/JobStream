# JobStream executor plugins

Place application-owned executor provider JARs in this directory before enabling the Compose `worker` profile. The directory is mounted read-only at `/opt/jobstream/plugins` and included in the Java classpath.

Each plugin must provide a `META-INF/services/io.github.pandeyayushk.jobstream.executor.JobExecutorProvider` descriptor and implement `JobExecutorProvider` against the JobStream API. The repository contains no production executor provider; the Worker intentionally refuses to start with an empty registry.

For the exact executor and registration contracts, concurrency requirements, and Windows/POSIX classpath launch examples, see [Creating executor plugins](../docs/guides/creating-executors.md). On Windows, `worker.bat` includes JARs from this directory; `js.bat` launches with `java -jar` and does not load external plugin JARs.

Do not put secrets in a plugin JAR. Keep plugin build artifacts out of source control; `.gitignore` excludes `*.jar` here.
