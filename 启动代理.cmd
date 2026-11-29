@echo off
chcp 65001 >nul
setlocal DisableDelayedExpansion
title Hachimi DeepSeek - One Click
where node >nul 2>nul
if errorlevel 1 (
    echo Node.js not found. Please install Node.js.
    pause
    exit /b 1
)
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0start-all.ps1" %*
set "RESULT=%ERRORLEVEL%"
echo.
if "%RESULT%"=="0" (
    echo Setup complete. dsh Web and adapter run in their own windows.
) else (
    echo Setup FAILED. Read the messages above.
)
pause
exit /b %RESULT%
