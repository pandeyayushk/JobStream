@echo off
setlocal
set "ROOT=%~dp0"
set "APP_JAR=%ROOT%target\jobstream-1.0-SNAPSHOT.jar"
set "PLUGIN_DIR=%ROOT%plugins"
set "RUN_WORKER_ARGS=1"

where java >nul 2>nul
if errorlevel 1 goto java_missing
if /I "%~1"=="--rebuild" goto explicit_rebuild
if exist "%APP_JAR%" goto launch
goto build

:explicit_rebuild
if not "%~2"=="" goto rebuild_usage
set "RUN_WORKER_ARGS=0"
goto build

:build
where mvn >nul 2>nul
if errorlevel 1 goto maven_missing
echo Building JobStream without running Redis integration tests...
pushd "%ROOT%"
call mvn -DskipTests package
set "BUILD_CODE=%ERRORLEVEL%"
popd
if not "%BUILD_CODE%"=="0" goto build_failed
if not exist "%APP_JAR%" goto jar_missing
if "%RUN_WORKER_ARGS%"=="0" goto launch_worker
goto launch

:launch
java -cp "%APP_JAR%;%PLUGIN_DIR%\*" io.github.pandeyayushk.jobstream.cli.JobStreamCli worker run %*
set "EXIT_CODE=%ERRORLEVEL%"
endlocal & exit /b %EXIT_CODE%

:launch_worker
java -cp "%APP_JAR%;%PLUGIN_DIR%\*" io.github.pandeyayushk.jobstream.cli.JobStreamCli worker run
set "EXIT_CODE=%ERRORLEVEL%"
endlocal & exit /b %EXIT_CODE%

:java_missing
echo Java was not found. Install a Java 21 JDK and add java.exe to PATH.
endlocal & exit /b 9009

:maven_missing
echo Maven was not found. Install Maven 3.9 or later and add mvn.cmd to PATH.
endlocal & exit /b 9009

:rebuild_usage
echo --rebuild must be used alone. Build first with mvn -DskipTests package to pass Worker options.
endlocal & exit /b 2

:jar_missing
echo Maven completed but the executable JAR was not created: "%APP_JAR%"
endlocal & exit /b 1

:build_failed
set "EXIT_CODE=%BUILD_CODE%"
echo JobStream build failed with exit code %EXIT_CODE%.
endlocal & exit /b %EXIT_CODE%
