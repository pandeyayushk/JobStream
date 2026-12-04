@echo off
setlocal
pushd "%~dp0"
if errorlevel 1 exit /b 1

if /I "%~1"=="start" goto start
if /I "%~1"=="stop" goto stop
if /I "%~1"=="status" goto status

echo Usage: test-redis.bat start^|stop^|status
echo Starts or stops only the dedicated disposable Redis from compose.test-redis.yaml.
popd
exit /b 2

:start
docker compose -f compose.test-redis.yaml up -d --wait
set "RESULT=%ERRORLEVEL%"
goto done

:stop
docker compose -f compose.test-redis.yaml stop test-redis
set "RESULT=%ERRORLEVEL%"
goto done

:status
docker compose -f compose.test-redis.yaml ps
set "RESULT=%ERRORLEVEL%"
goto done

:done
popd
exit /b %RESULT%
