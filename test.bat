@echo off
setlocal
pushd "%~dp0"
if errorlevel 1 exit /b 1

docker compose -f compose.test-redis.yaml up -d --wait
if errorlevel 1 (
    echo Could not start the dedicated test Redis. Docker Desktop must be running.
    popd
    exit /b 1
)

set "JOBSTREAM_TEST_REDIS_URI=redis://127.0.0.1:6381/0"
set "JOBSTREAM_REDIS_HOST=127.0.0.1"
set "JOBSTREAM_REDIS_PORT=6381"

echo Running the complete Maven test suite against disposable Redis at 127.0.0.1:6381.
mvn -Djobstream.build.directory=target/test-build -Dmaven.compiler.useIncrementalCompilation=false clean test
set "TEST_EXIT=%ERRORLEVEL%"

popd
exit /b %TEST_EXIT%
