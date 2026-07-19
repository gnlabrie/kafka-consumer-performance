@echo off
setlocal EnableExtensions EnableDelayedExpansion

set "KCT_BIN=%~1"
shift
set "KCT_MODE=%~1"
shift

if "%~1"=="" (
  if /I "%KCT_MODE%"=="RUN" (
    echo Usage: kafka-consumer-test.cmd ^<path-to-run-yaml^>
  ) else if /I "%KCT_MODE%"=="VALIDATE" (
    echo Usage: validate-config.cmd ^<path-to-run-yaml^>
  ) else (
    echo Usage: show-effective-config.cmd ^<path-to-run-yaml^>
  )
  exit /b 1
)

if "%KCT_BIN:~-1%"=="\" set "KCT_BIN=%KCT_BIN:~0,-1%"
for %%I in ("%KCT_BIN%\..") do set "KCT_PROJECT_ROOT=%%~fI"

set "KCT_CONFIG=%~f1"
if not exist "%KCT_CONFIG%" (
  echo Config file not found: %KCT_CONFIG%
  exit /b 1
)

set "JVM_OPTS="
if /I "%KCT_DEBUG%"=="true" (
  set "JVM_OPTS=-agentlib:jdwp=transport=dt_socket,server=y,suspend=n,address=*:5005"
)

set "SPRING_ARGS=--spring.config.additional-location=file:%KCT_CONFIG%"
if /I "%KCT_MODE%"=="VALIDATE" (
  set "SPRING_ARGS=%SPRING_ARGS% --kafka-consumer-test.execution-mode=VALIDATE"
) else if /I "%KCT_MODE%"=="SHOW_EFFECTIVE_CONFIG" (
  set "SPRING_ARGS=%SPRING_ARGS% --kafka-consumer-test.execution-mode=SHOW_EFFECTIVE_CONFIG"
)

set "KCT_JAR="
for %%F in ("!KCT_PROJECT_ROOT!\target\kafka-consumer-test-tool-*.jar") do (
  set "CAND=%%~fF"
  echo !CAND! | findstr /I /C:"sources" /C:"javadoc" /C:".original" >nul
  if errorlevel 1 (
    set "KCT_JAR=!CAND!"
    goto :run
  )
)

:run
if defined KCT_JAR (
  if exist "!KCT_JAR!" (
    if defined JVM_OPTS (
      java !JVM_OPTS! -jar "!KCT_JAR!" !SPRING_ARGS!
    ) else (
      java -jar "!KCT_JAR!" !SPRING_ARGS!
    )
    exit /b !ERRORLEVEL!
  )
)

if defined JVM_OPTS (
  call "!KCT_PROJECT_ROOT!\mvnw.cmd" -q spring-boot:run "-Dspring-boot.run.jvmArguments=!JVM_OPTS!" "-Dspring-boot.run.arguments=!SPRING_ARGS!"
) else (
  call "!KCT_PROJECT_ROOT!\mvnw.cmd" -q spring-boot:run "-Dspring-boot.run.arguments=!SPRING_ARGS!"
)
exit /b !ERRORLEVEL!
