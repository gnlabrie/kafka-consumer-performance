@echo off
call "%~dp0kct-common.cmd" "%~dp0" VALIDATE %*
exit /b %ERRORLEVEL%
