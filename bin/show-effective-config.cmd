@echo off
call "%~dp0kct-common.cmd" "%~dp0" SHOW_EFFECTIVE_CONFIG %*
exit /b %ERRORLEVEL%
