@echo off
setlocal
set "APP_JAR=%~dp0target\jobstream-1.0-SNAPSHOT.jar"
set "PLUGIN_DIR=%~dp0plugins"
if not exist "%APP_JAR%" (
  echo JobStream JAR not found: "%APP_JAR%"
  echo Build it first with: mvn package
  endlocal & exit /b 1
)
java -cp "%APP_JAR%;%PLUGIN_DIR%\*" io.github.pandeyayushk.jobstream.cli.JobStreamCli worker run %*
set "EXIT_CODE=%ERRORLEVEL%"
endlocal & exit /b %EXIT_CODE%
