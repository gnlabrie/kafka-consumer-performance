@echo off
call "%~dp0kct-common.cmd" "%~dp0" RUN %*
exit /b %ERRORLEVEL%
