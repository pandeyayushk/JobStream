# syntax=docker/dockerfile:1.7

FROM maven:3.9.14-eclipse-temurin-21 AS build
WORKDIR /workspace

COPY pom.xml ./pom.xml
COPY src/main ./src/main
RUN mvn --batch-mode --no-transfer-progress -DskipTests package

FROM eclipse-temurin:21.0.13.1_2-jre-alpine-3.23

RUN addgroup -S -g 10001 jobstream \
    && adduser -S -D -H -u 10001 -G jobstream jobstream \
    && mkdir -p /opt/jobstream/plugins \
    && chown -R jobstream:jobstream /opt/jobstream

WORKDIR /opt/jobstream
COPY --from=build --chown=jobstream:jobstream \
    /workspace/target/jobstream-1.0-SNAPSHOT.jar /opt/jobstream/jobstream.jar

ENV JOBSTREAM_PLUGIN_DIR=/opt/jobstream/plugins
USER 10001:10001
STOPSIGNAL SIGTERM

# The mounted plugin wildcard is on the system classpath, so ServiceLoader sees
# application JobExecutorProvider implementations without changing the shaded JAR.
ENTRYPOINT ["java", "-cp", "/opt/jobstream/jobstream.jar:/opt/jobstream/plugins/*", "io.github.pandeyayushk.jobstream.cli.JobStreamCli"]
